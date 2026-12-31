//! The `tp` command.

use std::process::ExitCode;

fn main() -> ExitCode {
    tp_cli::run(tp_cli::Strategies::examples())
}
