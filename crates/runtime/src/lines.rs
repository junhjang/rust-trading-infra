//! Files with one JSON object per line, written on a thread of their own.

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fs::{File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::Path;
use std::sync::mpsc::{RecvTimeoutError, Sender, channel};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Lines are written to the file at least this often.
const FLUSH: Duration = Duration::from_secs(1);

/// Appends to a file. The caller never waits for the disk.
pub(crate) struct Lines<T> {
    sender: Option<Sender<T>>,
    writer: Option<JoinHandle<io::Result<()>>>,
}

impl<T: Serialize + DeserializeOwned + Send + 'static> Lines<T> {
    /// Opens the file, and cuts off a last line that a crash left half written. Lines that `is_urgent` picks do not
    /// wait to be written, and `last` is written when the file is closed.
    pub(crate) fn open(path: &Path, is_urgent: fn(&T) -> bool, last: Option<T>) -> io::Result<Lines<T>> {
        let whole = read::<T>(path).map(|(_, whole)| whole).or_else(|e| match e.kind() {
            io::ErrorKind::NotFound => Ok(0),
            _ => Err(e),
        })?;
        let file = OpenOptions::new().append(true).create(true).open(path)?;
        file.set_len(whole)?;
        let (sender, lines) = channel::<T>();
        let name = path.file_stem().unwrap_or_default().to_string_lossy().into_owned();
        let writer = tp_threads::spawn_shared(name, move || {
            let (mut out, mut flushed) = (BufWriter::new(file), Instant::now());
            loop {
                match lines.recv_timeout(FLUSH.saturating_sub(flushed.elapsed())) {
                    Ok(line) => {
                        write(&mut out, &line)?;
                        if !is_urgent(&line) && flushed.elapsed() < FLUSH {
                            continue;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => {
                        last.iter().try_for_each(|line| write(&mut out, line))?;
                        return out.flush();
                    }
                }
                out.flush()?;
                flushed = Instant::now();
            }
        })?;
        Ok(Lines { sender: Some(sender), writer: Some(writer) })
    }

    /// Returns false if the file can no longer be written.
    pub(crate) fn push(&self, line: T) -> bool {
        self.sender.as_ref().is_some_and(|s| s.send(line).is_ok())
    }
}

impl<T> Lines<T> {
    /// Writes what is left, and returns the first error if there was one.
    pub(crate) fn close(&mut self) -> io::Result<()> {
        drop(self.sender.take());
        match self.writer.take().map(JoinHandle::join) {
            Some(Ok(result)) => result,
            Some(Err(_)) => Err(io::Error::other("the thread that writes the file panicked")),
            None => Ok(()),
        }
    }
}

impl<T> Drop for Lines<T> {
    fn drop(&mut self) {
        let name = self.writer.as_ref().and_then(|w| w.thread().name()).unwrap_or_default().to_owned();
        if let Err(e) = self.close() {
            eprintln!("the file {name}.jsonl is incomplete: {e}");
        }
    }
}

fn write<T: Serialize>(mut out: impl Write, line: &T) -> io::Result<()> {
    serde_json::to_writer(&mut out, line)?;
    out.write_all(b"\n")
}

/// Reads a file, and returns the size of its complete lines. Leaves out a last line that was cut off by a crash.
pub(crate) fn read<T: DeserializeOwned>(path: &Path) -> io::Result<(Vec<T>, u64)> {
    let mut reader = BufReader::new(File::open(path)?);
    // Read as bytes: a crash can cut a character in two.
    let (mut all, mut whole, mut line) = (Vec::new(), 0, Vec::new());
    loop {
        line.clear();
        let length = reader.read_until(b'\n', &mut line)?;
        if !line.ends_with(b"\n") {
            return Ok((all, whole));
        }
        all.push(serde_json::from_slice(&line)?);
        whole += length as u64;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serializer};

    /// Cannot be written, like any line on a full disk.
    #[derive(Deserialize)]
    struct Unwritable;

    impl Serialize for Unwritable {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("disk full"))
        }
    }

    #[test]
    fn closing_returns_the_error_of_the_thread_that_writes() {
        let dir = tempfile::tempdir().unwrap();
        let mut lines = Lines::open(&dir.path().join("lines.jsonl"), |_| false, None).unwrap();
        assert!(lines.push(Unwritable));
        assert!(lines.close().unwrap_err().to_string().contains("disk full"));
    }
}
