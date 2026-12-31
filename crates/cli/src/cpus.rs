//! Which CPUs the threads of a command run on. Only Linux can do this.

use clap::Args;
use tp_threads::{allowed_cpus, pin, set_shared};

#[derive(Args, Clone, Debug, Default)]
pub struct Cpus {
    /// CPUs for all threads without one of their own, separated by commas (Linux)
    #[arg(long, value_delimiter = ',')]
    shared_cpus: Vec<usize>,
    /// A CPU for the thread of the core alone (Linux)
    #[arg(long, requires = "shared_cpus")]
    core_cpu: Option<usize>,
    /// A CPU for each market data thread, separated by commas (Linux)
    #[arg(long, value_delimiter = ',', requires = "shared_cpus")]
    feed_cpus: Vec<usize>,
}

impl Cpus {
    /// Call it before any thread is started. Moves this thread to the shared CPUs, where the threads that it starts
    /// stay too.
    pub fn apply_shared(&self) -> Result<(), String> {
        if self.shared_cpus.is_empty() {
            return Ok(());
        }
        self.check()?;
        let Some(allowed) = allowed_cpus().map_err(|e| e.to_string())? else {
            say!("CPUs are assigned on Linux only. Running without.");
            return Ok(());
        };
        let mut wanted = self.shared_cpus.iter().chain(self.own());
        if let Some(cpu) = wanted.find(|cpu| !allowed.contains(cpu)) {
            return Err(format!("CPU {cpu} is not available, only {allowed:?}"));
        }
        set_shared(&self.shared_cpus).map(|_| ()).map_err(|e| e.to_string())
    }

    /// Call it in the thread of the core, after the threads that share were started.
    pub fn pin_core(&self) -> Result<(), String> {
        self.core_cpu.map_or(Ok(false), pin).map(|_| ()).map_err(|e| format!("--core-cpu: {e}"))
    }

    /// Call it in the market data thread with this number, from 0. It stays on the shared CPUs if there is none for it.
    pub fn pin_feed(&self, number: usize) -> Result<(), String> {
        let cpu = self.feed_cpus.get(number).copied();
        cpu.map_or(Ok(false), pin).map(|_| ()).map_err(|e| format!("--feed-cpus: {e}"))
    }

    /// The CPUs that belong to one thread each.
    fn own(&self) -> impl Iterator<Item = &usize> {
        self.core_cpu.iter().chain(&self.feed_cpus)
    }

    fn check(&self) -> Result<(), String> {
        let own: Vec<_> = self.own().collect();
        for (at, cpu) in own.iter().enumerate() {
            if self.shared_cpus.contains(cpu) || own[..at].contains(cpu) {
                return Err(format!("CPU {cpu} is given twice, but a thread should have it alone"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cpu_of_one_thread_is_not_given_to_another() {
        let check = |shared: &[usize], core, feeds: &[usize]| {
            Cpus { shared_cpus: shared.into(), core_cpu: core, feed_cpus: feeds.into() }.check().is_ok()
        };
        assert!(check(&[0, 1], Some(2), &[3, 4]) && check(&[0], None, &[]));
        assert!(!check(&[0, 1], Some(1), &[]));
        assert!(!check(&[0, 1], Some(2), &[2]));
        assert!(!check(&[0, 1], None, &[3, 3]));
    }
}
