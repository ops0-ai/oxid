//! `println!`, `print!`, `eprintln!` and `eprint!` for the whole crate (they shadow std's). A
//! closed stdout or stderr (`oxid apply | head`, a log forwarder gone) must not kill a run that
//! holds locks or has an open run row: once [`run_started`] (called before taking locks),
//! output to it fails (a closed pipe, or a terminal hung up, which fails with EIO) is dropped and
//! the run finishes; so is any output after a SIGHUP, the terminal being gone. Before that, it
//! panics as std's does, and the panic hook exits quietly (141).

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};

static RUN_STARTED: AtomicBool = AtomicBool::new(false);

/// Set by the SIGHUP handler (see `state::lock::note_interrupts`): the terminal may be gone.
pub(crate) static HUNG_UP: AtomicBool = AtomicBool::new(false);

/// This process now changes state: from here on, a closed stdout no longer stops it.
pub fn run_started() {
    RUN_STARTED.store(true, Ordering::Relaxed);
}

/// Whether [`run_started`] was called.
pub fn is_run_started() -> bool {
    RUN_STARTED.load(Ordering::Relaxed)
}

#[doc(hidden)]
pub fn print(args: std::fmt::Arguments<'_>, newline: bool) {
    write(std::io::stdout().lock(), "stdout", args, newline);
}

#[doc(hidden)]
pub fn eprint(args: std::fmt::Arguments<'_>, newline: bool) {
    write(std::io::stderr().lock(), "stderr", args, newline);
}

fn write(mut out: impl Write, name: &str, args: std::fmt::Arguments<'_>, newline: bool) {
    let written = out.write_fmt(args).and_then(|()| {
        if newline {
            out.write_all(b"\n")
        } else {
            Ok(())
        }
    });
    if let Err(e) = written {
        if RUN_STARTED.load(Ordering::Relaxed) || HUNG_UP.load(Ordering::Relaxed) {
            return;
        }
        drop(out);
        panic!("failed printing to {name}: {e}");
    }
}

macro_rules! println {
    () => {
        $crate::stdout::print(format_args!(""), true)
    };
    ($($arg:tt)*) => {
        $crate::stdout::print(format_args!($($arg)*), true)
    };
}

#[allow(unused_macros)]
macro_rules! print {
    ($($arg:tt)*) => {
        $crate::stdout::print(format_args!($($arg)*), false)
    };
}

macro_rules! eprintln {
    () => {
        $crate::stdout::eprint(format_args!(""), true)
    };
    ($($arg:tt)*) => {
        $crate::stdout::eprint(format_args!($($arg)*), true)
    };
}

#[allow(unused_macros)]
macro_rules! eprint {
    ($($arg:tt)*) => {
        $crate::stdout::eprint(format_args!($($arg)*), false)
    };
}
