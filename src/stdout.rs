//! `println!` and `print!` for the whole crate (they shadow std's). A closed stdout (`oxid apply
//! | head`) must not kill a run that holds locks or has an open run row: once [`run_started`]
//! (called before taking locks), output to it is dropped and the run finishes. Before that, it
//! panics as std's does, and the panic hook exits quietly (141).

use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};

static RUN_STARTED: AtomicBool = AtomicBool::new(false);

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
    let mut out = std::io::stdout().lock();
    let written = out.write_fmt(args).and_then(|()| {
        if newline {
            out.write_all(b"\n")
        } else {
            Ok(())
        }
    });
    if let Err(e) = written {
        if e.kind() == std::io::ErrorKind::BrokenPipe && RUN_STARTED.load(Ordering::Relaxed) {
            return;
        }
        drop(out);
        panic!("failed printing to stdout: {e}");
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
