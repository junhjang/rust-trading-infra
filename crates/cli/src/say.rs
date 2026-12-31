/// Prints a line like `println!`, but ends the program quietly if nobody reads the output any more, as in
/// `tp status … | head`.
macro_rules! say {
    ($($text:tt)*) => {{
        use std::io::Write;
        if writeln!(std::io::stdout(), $($text)*).is_err() {
            std::process::exit(1);
        }
    }};
}
