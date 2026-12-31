//! Ctrl-C and SIGTERM end a command in an orderly way. A second one ends it at once.

use signal_hook::consts::TERM_SIGNALS;
use signal_hook::flag;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Returns a function that tells whether the program was asked to stop.
pub fn when_asked() -> Result<impl Fn() -> bool + Sync, String> {
    let asked = Arc::new(AtomicBool::new(false));
    for signal in TERM_SIGNALS {
        // The order matters: the first signal only sets the flag, because the flag is still unset when the
        // shutdown looks at it.
        flag::register_conditional_shutdown(*signal, 1, asked.clone()).map_err(|e| e.to_string())?;
        flag::register(*signal, asked.clone()).map_err(|e| e.to_string())?;
    }
    Ok(move || asked.load(Ordering::Relaxed))
}
