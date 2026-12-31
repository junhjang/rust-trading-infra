//! Keeps a hot thread on a CPU of its own, and all other threads away from it.
//!
//! [`set_shared`] says where ordinary threads run, and [`pin`] keeps a hot thread on one CPU. On Linux, a new thread
//! runs on the CPUs of the thread that started it, so whatever a pinned thread starts would share its CPU. Start such
//! threads with [`spawn_shared`].
//!
//! Only Linux can do this. Elsewhere nothing is placed, and everything runs as usual.

use std::io;
use std::sync::{Mutex, OnceLock, PoisonError};
use std::thread::{Builder, JoinHandle};

/// Whether this system can place threads. True on Linux.
pub const CAN_PLACE: bool = cfg!(target_os = "linux");

/// The CPUs of threads that are not pinned.
static SHARED: OnceLock<Vec<usize>> = OnceLock::new();

/// Held while [`SHARED`] is decided, so a thread that comes second with other CPUs is not moved. [`SHARED`] alone would
/// tell it only after it was moved. The lock guards no data, so it can be used after a panic too.
static DECIDING: Mutex<()> = Mutex::new(());

/// The CPUs this thread may run on, in ascending order. `None` where threads cannot be placed.
///
/// Before the first [`pin`] or [`set_shared`], these are the CPUs that the process was given.
pub fn allowed_cpus() -> io::Result<Option<Vec<usize>>> {
    os::allowed()
}

/// Keeps the calling thread on one CPU. `Ok(false)` where threads cannot be placed. After an error, for example because
/// this process may not use that CPU, the thread is where it was.
pub fn pin(cpu: usize) -> io::Result<bool> {
    os::place(&[cpu])
}

/// Sets the CPUs for every thread that is not pinned, once per process, and moves the calling thread there.
/// Threads that run already stay where they are. `Ok(false)` where threads cannot be placed. After an error, the
/// calling thread is where it was.
pub fn set_shared(cpus: &[usize]) -> io::Result<bool> {
    let mut wanted = cpus.to_vec();
    wanted.sort_unstable();
    wanted.dedup();
    let _deciding = DECIDING.lock().unwrap_or_else(PoisonError::into_inner);
    if SHARED.get().is_some_and(|shared| *shared != wanted) {
        return Err(invalid("the shared CPUs of this process are already set".into()));
    }
    let is_placed = os::place(&wanted)?;
    if is_placed {
        SHARED.get_or_init(|| wanted);
    }
    Ok(is_placed)
}

/// Starts a thread on the shared CPUs. Without [`set_shared`], it is an ordinary thread. If it cannot be moved there, it
/// says so on stderr and runs `f` where it is. The error is that of a thread that could not be started.
pub fn spawn_shared<T, F>(name: impl Into<String>, f: F) -> io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    Builder::new().name(name.into()).spawn(move || {
        if let Some(cpus) = SHARED.get()
            && let Err(e) = os::place(cpus)
        {
            let thread = std::thread::current();
            eprintln!("the thread {} is not on the shared CPUs: {e}", thread.name().unwrap_or_default());
        }
        f()
    })
}

fn invalid(why: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, why)
}

#[cfg(target_os = "linux")]
mod os {
    use super::invalid;
    use rustix::thread::{CpuSet, sched_getaffinity, sched_setaffinity};
    use std::io;

    fn numbers(set: &CpuSet) -> Vec<usize> {
        (0..CpuSet::MAX_CPU).filter(|cpu| set.is_set(*cpu)).collect()
    }

    pub(super) fn allowed() -> io::Result<Option<Vec<usize>>> {
        Ok(Some(numbers(&sched_getaffinity(None)?)))
    }

    /// Moves the calling thread. `cpus` are in ascending order.
    pub(super) fn place(cpus: &[usize]) -> io::Result<bool> {
        let mut wanted = CpuSet::new();
        for cpu in cpus {
            // `CpuSet::set` panics beyond its size.
            if *cpu >= CpuSet::MAX_CPU {
                return Err(invalid(format!("there is no CPU {cpu}")));
            }
            wanted.set(*cpu);
        }
        let before = sched_getaffinity(None)?;
        sched_setaffinity(None, &wanted).map_err(|e| invalid(format!("CPUs {cpus:?}: {e}")))?;
        // Linux leaves out CPUs that this process cannot use, as long as one is left.
        let now = sched_getaffinity(None)?;
        if now != wanted {
            sched_setaffinity(None, &before)?;
            return Err(invalid(format!("of the CPUs {cpus:?}, only {:?} can be used", numbers(&now))));
        }
        Ok(true)
    }
}

#[cfg(not(target_os = "linux"))]
mod os {
    use std::io;

    pub(super) fn allowed() -> io::Result<Option<Vec<usize>>> {
        Ok(None)
    }

    pub(super) fn place(_: &[usize]) -> io::Result<bool> {
        Ok(false)
    }
}

#[cfg(all(test, not(target_os = "linux")))]
mod tests {
    use super::*;

    #[test]
    fn off_linux_nothing_is_placed() {
        assert_eq!(allowed_cpus().unwrap(), None);
        assert!(!pin(0).unwrap() && !set_shared(&[0]).unwrap());
        let thread = spawn_shared("worker", || std::thread::current().name().map(String::from)).unwrap();
        assert_eq!(thread.join().unwrap().as_deref(), Some("worker"));
    }
}
