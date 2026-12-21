pub mod console;
#[cfg(feature = "local_debug_collector")]
pub mod local_debug_collector;

use super::Batch;

/// Where a worker's spans go. Each worker has its own, built on it.
pub trait Collector {
    /// Called with everything ended since the last call returned. Nothing this
    /// or the tasks it spawns record is exported in turn.
    fn export(&mut self, batch: &Batch) -> impl Future<Output = ()>;
}
