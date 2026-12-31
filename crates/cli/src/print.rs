//! Prints lines without ever waiting for whoever reads them.

use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::time::Duration;
use tp_collector::{Clock, SystemClock};

/// Lines that can wait. If there are more, they are left out.
const QUEUE: usize = 1_000;
/// How long the end waits for the lines before it.
const LAST_LINES: Duration = Duration::from_secs(1);

/// Prints on a thread of its own. A terminal stopped with Ctrl-S, or a program that does not read its input,
/// holds up only that thread.
pub struct Printer {
    queue: SyncSender<Item>,
    left_out: AtomicU64,
}

enum Item {
    Line(String),
    /// Everything before this has been printed.
    Mark(SyncSender<()>),
}

impl Printer {
    pub fn start(mut out: impl Write + Send + 'static) -> Self {
        let (queue, items) = sync_channel(QUEUE);
        std::thread::spawn(move || {
            for item in items {
                match item {
                    // It goes on if nobody reads the output any more. `println!` would panic.
                    Item::Line(line) => _ = writeln!(out, "{line}"),
                    Item::Mark(printed) => _ = printed.send(()),
                }
            }
        });
        Printer { queue, left_out: AtomicU64::new(0) }
    }

    pub fn line(&self, line: String) {
        if !self.tell_left_out() || self.queue.try_send(Item::Line(line)).is_err() {
            self.left_out.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Says how many lines were left out, if there is room for that. Returns false if there is none. Call it now
    /// and then, because there may be no line after them.
    pub fn tell_left_out(&self) -> bool {
        let count = self.left_out.swap(0, Ordering::Relaxed);
        if count == 0 {
            return true;
        }
        let line = format!("{} {count} lines were left out, because nobody read them", SystemClock.now());
        let is_sent = self.queue.try_send(Item::Line(line)).is_ok();
        if !is_sent {
            self.left_out.fetch_add(count, Ordering::Relaxed);
        }
        is_sent
    }

    /// Waits until everything is printed, but only a moment if nobody reads it. Call it at the end.
    pub fn finish(&self) {
        let (mark, printed) = sync_channel(1);
        if self.queue.try_send(Item::Mark(mark)).is_ok() {
            let _ = printed.recv_timeout(LAST_LINES);
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use std::sync::mpsc::{Receiver, Sender, channel};

    /// A terminal that says when it gets something, and prints it once it may go on.
    struct Terminal {
        reached: Sender<()>,
        go_on: Receiver<()>,
        shown: Sender<Vec<u8>>,
    }

    impl Write for Terminal {
        fn write(&mut self, text: &[u8]) -> std::io::Result<usize> {
            let _ = self.reached.send(());
            // Fails once the test does not hold it up any more.
            let _ = self.go_on.recv();
            self.shown.send(text.to_vec()).unwrap();
            Ok(text.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_paused_terminal_holds_up_nothing_and_shows_later_how_many_lines_are_missing() {
        let ((reached, is_reached), (hold, go_on), (shown, screen)) = (channel(), channel(), channel());
        let printer = Printer::start(Terminal { reached, go_on, shown });
        printer.line("first".into());
        is_reached.recv().unwrap();
        for n in 1..=QUEUE + 5 {
            printer.line(format!("line {n}"));
        }
        assert!(!printer.tell_left_out(), "there is no room yet");
        drop(hold);
        while !printer.tell_left_out() {
            std::thread::yield_now();
        }
        drop(printer);
        let screen = String::from_utf8(screen.into_iter().flatten().collect()).unwrap();
        let lines: Vec<&str> = screen.lines().collect();
        assert_eq!(lines.len(), 1 + QUEUE + 1);
        assert_eq!((lines[0], lines[QUEUE]), ("first", format!("line {QUEUE}").as_str()));
        assert!(lines[QUEUE + 1].ends_with(" 5 lines were left out, because nobody read them"), "{lines:?}");
    }
}
