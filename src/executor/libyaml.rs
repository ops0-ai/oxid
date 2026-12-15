//! A safe wrapper over the libyaml parser and emitter (`unsafe-libyaml`, the C library
//! transpiled to Rust). OpenTofu's `yamldecode` / `yamlencode` (go-cty-yaml) drive a Go port of
//! the same library event by event, so driving this one the same way gives the same values and
//! the same bytes. Every `unsafe` block of the function library is in this file.

use std::ffi::{c_void, CStr};
use std::mem::MaybeUninit;
use std::ptr::{self, addr_of_mut};

use anyhow::{bail, Result};
use unsafe_libyaml as unsafe_sys;

/// The style a scalar was written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Style {
    Plain,
    SingleQuoted,
    DoubleQuoted,
    Literal,
    Folded,
}

/// A parse event (stream and document markers included, so callers can check for one document).
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    StreamStart,
    StreamEnd,
    DocumentStart,
    DocumentEnd,
    Alias(String),
    Scalar {
        anchor: String,
        tag: String,
        value: String,
        style: Style,
    },
    SequenceStart {
        anchor: String,
        tag: String,
    },
    SequenceEnd,
    MappingStart {
        anchor: String,
        tag: String,
    },
    MappingEnd,
}

/// Owns a heap-allocated libyaml struct that libyaml keeps pointers into, so it never moves.
struct Pinned<T> {
    ptr: *mut T,
    drop_fn: unsafe fn(*mut T),
}

impl<T> Drop for Pinned<T> {
    fn drop(&mut self) {
        // SAFETY: `ptr` came from `Box::into_raw` of an initialized `T` (see `pinned`), and
        // `drop_fn` releases what libyaml allocated inside it before the box is freed, once.
        unsafe {
            (self.drop_fn)(self.ptr);
            drop(Box::from_raw(self.ptr));
        }
    }
}

/// Allocates a `T`, runs libyaml's initializer on it, and frees it with `drop_fn`.
fn pinned<T>(init: unsafe fn(*mut T) -> bool, drop_fn: unsafe fn(*mut T)) -> Result<Pinned<T>> {
    let raw = Box::into_raw(Box::new(MaybeUninit::<T>::uninit())).cast::<T>();
    // SAFETY: `raw` is a valid allocation for a `T`; libyaml's initializers write every field
    // (they memset the struct first), so it is initialized when they succeed.
    if !unsafe { init(raw) } {
        // SAFETY: the box was never initialized: free it as the uninitialized type it is.
        drop(unsafe { Box::from_raw(raw.cast::<MaybeUninit<T>>()) });
        bail!("failed to initialize the YAML library");
    }
    Ok(Pinned { ptr: raw, drop_fn })
}

/// A NUL-terminated string libyaml owns, or `""` for null.
///
/// SAFETY: `p` must be null or point to a NUL-terminated string valid for the call.
unsafe fn c_string(p: *const u8) -> String {
    if p.is_null() {
        return String::new();
    }
    // SAFETY: as the caller guarantees.
    unsafe { CStr::from_ptr(p.cast()) }
        .to_string_lossy()
        .into_owned()
}

/// libyaml's description of a failure, as go-yaml words it.
fn problem(problem: *const i8, mark: unsafe_sys::yaml_mark_t) -> String {
    // SAFETY: libyaml sets `problem` to null or a static NUL-terminated message.
    let text = unsafe { c_string(problem.cast()) };
    format!(
        "on line {}, column {}: {}",
        mark.line + 1,
        mark.column + 1,
        text
    )
}

/// Every event of `input`, up to the first error.
pub fn parse(input: &str) -> Result<Vec<Event>> {
    unsafe fn init(p: *mut unsafe_sys::yaml_parser_t) -> bool {
        // SAFETY: as `pinned` guarantees, `p` is a writable allocation for a parser.
        unsafe { unsafe_sys::yaml_parser_initialize(p) }.ok
    }
    let parser = pinned::<unsafe_sys::yaml_parser_t>(init, unsafe_sys::yaml_parser_delete)?;
    let bytes = input.as_bytes();
    // SAFETY: the parser is initialized; libyaml reads `bytes` only while `parser` lives, and
    // `bytes` (borrowed from `input`) outlives this function's use of the parser.
    unsafe {
        unsafe_sys::yaml_parser_set_encoding(parser.ptr, unsafe_sys::YAML_UTF8_ENCODING);
        unsafe_sys::yaml_parser_set_input_string(parser.ptr, bytes.as_ptr(), bytes.len() as u64);
    }
    let mut events = Vec::new();
    loop {
        let mut raw = MaybeUninit::<unsafe_sys::yaml_event_t>::uninit();
        // SAFETY: `parser` is initialized and `raw` is writable; on success libyaml fills it.
        if unsafe { unsafe_sys::yaml_parser_parse(parser.ptr, raw.as_mut_ptr()) }.fail {
            // SAFETY: after a failure the parser's error fields are set.
            let (p, mark) = unsafe {
                let parser = &*parser.ptr;
                (parser.problem, parser.problem_mark)
            };
            bail!("{}", problem(p, mark));
        }
        let ev = raw.as_mut_ptr();
        // SAFETY: the event was filled by a successful parse; the union member read matches
        // its type, and its strings are valid until `yaml_event_delete`.
        let event = unsafe {
            let e = &*ev;
            let style = |s: unsafe_sys::yaml_scalar_style_t| match s {
                unsafe_sys::YAML_SINGLE_QUOTED_SCALAR_STYLE => Style::SingleQuoted,
                unsafe_sys::YAML_DOUBLE_QUOTED_SCALAR_STYLE => Style::DoubleQuoted,
                unsafe_sys::YAML_LITERAL_SCALAR_STYLE => Style::Literal,
                unsafe_sys::YAML_FOLDED_SCALAR_STYLE => Style::Folded,
                _ => Style::Plain,
            };
            match e.type_ {
                unsafe_sys::YAML_STREAM_START_EVENT => Event::StreamStart,
                unsafe_sys::YAML_STREAM_END_EVENT => Event::StreamEnd,
                unsafe_sys::YAML_DOCUMENT_START_EVENT => Event::DocumentStart,
                unsafe_sys::YAML_DOCUMENT_END_EVENT => Event::DocumentEnd,
                unsafe_sys::YAML_ALIAS_EVENT => Event::Alias(c_string(e.data.alias.anchor)),
                unsafe_sys::YAML_SCALAR_EVENT => {
                    let s = e.data.scalar;
                    let value = std::slice::from_raw_parts(s.value, s.length as usize);
                    Event::Scalar {
                        anchor: c_string(s.anchor),
                        tag: c_string(s.tag),
                        value: String::from_utf8_lossy(value).into_owned(),
                        style: style(s.style),
                    }
                }
                unsafe_sys::YAML_SEQUENCE_START_EVENT => Event::SequenceStart {
                    anchor: c_string(e.data.sequence_start.anchor),
                    tag: c_string(e.data.sequence_start.tag),
                },
                unsafe_sys::YAML_SEQUENCE_END_EVENT => Event::SequenceEnd,
                unsafe_sys::YAML_MAPPING_START_EVENT => Event::MappingStart {
                    anchor: c_string(e.data.mapping_start.anchor),
                    tag: c_string(e.data.mapping_start.tag),
                },
                unsafe_sys::YAML_MAPPING_END_EVENT => Event::MappingEnd,
                _ => {
                    unsafe_sys::yaml_event_delete(ev);
                    bail!("unexpected YAML parser event");
                }
            }
        };
        // SAFETY: the event is initialized and deleted once.
        unsafe { unsafe_sys::yaml_event_delete(ev) };
        let done = event == Event::StreamEnd;
        events.push(event);
        if done {
            return Ok(events);
        }
    }
}

/// An event to emit (go-cty-yaml's encoder uses only these, inside one implicit document).
pub enum Out<'a> {
    Scalar(&'a str, Style),
    SequenceStart,
    SequenceEnd,
    MappingStart,
    MappingEnd,
}

struct Emitter {
    sys: unsafe_sys::yaml_emitter_t,
    out: Vec<u8>,
}

unsafe fn emitter_init(e: *mut Emitter) -> bool {
    // SAFETY: `e` points to an allocation for an `Emitter`; the emitter field is initialized by
    // libyaml and `out` is written before use.
    unsafe {
        addr_of_mut!((*e).out).write(Vec::new());
        unsafe_sys::yaml_emitter_initialize(addr_of_mut!((*e).sys)).ok
    }
}

unsafe fn emitter_delete(e: *mut Emitter) {
    // SAFETY: called once on an initialized `Emitter` (see `Pinned::drop`), which then frees the
    // box and with it `out`.
    unsafe { unsafe_sys::yaml_emitter_delete(addr_of_mut!((*e).sys)) }
}

unsafe fn write_handler(data: *mut c_void, buffer: *mut u8, size: u64) -> i32 {
    // SAFETY: `data` is the `Emitter` registered in `emit`, alive for the whole emit, and
    // libyaml passes a buffer of `size` readable bytes.
    unsafe {
        let e = data.cast::<Emitter>();
        (*e).out
            .extend_from_slice(std::slice::from_raw_parts(buffer, size as usize));
    }
    1
}

/// The YAML text of `events`, emitted as go-cty-yaml emits a value: UTF-8 output allowed, the
/// default width and indentation, one implicit document.
pub fn emit(events: &[Out]) -> Result<String> {
    let emitter = pinned::<Emitter>(emitter_init, emitter_delete)?;
    // SAFETY: the emitter is initialized and stays at this address until it is dropped, after
    // the last call below; `write_handler` receives that address.
    unsafe {
        let e = addr_of_mut!((*emitter.ptr).sys);
        unsafe_sys::yaml_emitter_set_unicode(e, true);
        unsafe_sys::yaml_emitter_set_output(e, write_handler, emitter.ptr.cast());
    }
    let emit_one = |init: &dyn Fn(*mut unsafe_sys::yaml_event_t) -> bool| -> Result<()> {
        let mut raw = MaybeUninit::<unsafe_sys::yaml_event_t>::uninit();
        // SAFETY: `init` fills the event (or fails without allocating); `yaml_emitter_emit`
        // takes ownership of a filled event and frees it, also on failure.
        unsafe {
            if !init(raw.as_mut_ptr()) {
                bail!("failed to build a YAML event");
            }
            let e = addr_of_mut!((*emitter.ptr).sys);
            if unsafe_sys::yaml_emitter_emit(e, raw.as_mut_ptr()).fail {
                // SAFETY: libyaml sets `problem` to null or a static message.
                bail!("{}", c_string((&*e).problem.cast()));
            }
        }
        Ok(())
    };
    // SAFETY (every closure below): the pointers passed are null or point to data that
    // outlives the call; libyaml copies strings into the event.
    emit_one(&|ev| unsafe {
        unsafe_sys::yaml_stream_start_event_initialize(ev, unsafe_sys::YAML_UTF8_ENCODING).ok
    })?;
    emit_one(&|ev| unsafe {
        unsafe_sys::yaml_document_start_event_initialize(
            ev,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            true,
        )
        .ok
    })?;
    for out in events {
        match out {
            Out::Scalar(value, style) => {
                let style = match style {
                    Style::Plain => unsafe_sys::YAML_PLAIN_SCALAR_STYLE,
                    Style::SingleQuoted => unsafe_sys::YAML_SINGLE_QUOTED_SCALAR_STYLE,
                    Style::DoubleQuoted => unsafe_sys::YAML_DOUBLE_QUOTED_SCALAR_STYLE,
                    Style::Literal => unsafe_sys::YAML_LITERAL_SCALAR_STYLE,
                    Style::Folded => unsafe_sys::YAML_FOLDED_SCALAR_STYLE,
                };
                let len = i32::try_from(value.len())?;
                emit_one(&|ev| unsafe {
                    unsafe_sys::yaml_scalar_event_initialize(
                        ev,
                        ptr::null(),
                        ptr::null(),
                        value.as_ptr(),
                        len,
                        true,
                        true,
                        style,
                    )
                    .ok
                })?;
            }
            Out::SequenceStart => emit_one(&|ev| unsafe {
                unsafe_sys::yaml_sequence_start_event_initialize(
                    ev,
                    ptr::null(),
                    ptr::null(),
                    true,
                    unsafe_sys::YAML_BLOCK_SEQUENCE_STYLE,
                )
                .ok
            })?,
            Out::SequenceEnd => {
                emit_one(&|ev| unsafe { unsafe_sys::yaml_sequence_end_event_initialize(ev).ok })?
            }
            Out::MappingStart => emit_one(&|ev| unsafe {
                unsafe_sys::yaml_mapping_start_event_initialize(
                    ev,
                    ptr::null(),
                    ptr::null(),
                    true,
                    unsafe_sys::YAML_BLOCK_MAPPING_STYLE,
                )
                .ok
            })?,
            Out::MappingEnd => {
                emit_one(&|ev| unsafe { unsafe_sys::yaml_mapping_end_event_initialize(ev).ok })?
            }
        }
    }
    emit_one(&|ev| unsafe { unsafe_sys::yaml_document_end_event_initialize(ev, true).ok })?;
    emit_one(&|ev| unsafe { unsafe_sys::yaml_stream_end_event_initialize(ev).ok })?;
    // SAFETY: emitting is finished; the buffer is read once before the emitter is dropped.
    let out = unsafe { std::mem::take(&mut (*emitter.ptr).out) };
    Ok(String::from_utf8(out)?)
}
