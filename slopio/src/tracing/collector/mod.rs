pub mod console;
mod health;
#[cfg(feature = "local_debug_collector")]
pub mod local_debug_collector;

use std::time::Duration;

use super::Batch;

pub(super) use health::Exporting;
pub use health::{Failure, Signal, export_lost, export_sent};

/// Where a worker's spans go, and its metrics if it takes them. Each worker has
/// its own, built on it.
///
/// What it cannot deliver it tells with [`export_lost`], and what it can with
/// [`export_sent`]: the runtime does the rest.
pub trait Collector {
    /// Called with everything ended since the last call returned. Nothing this
    /// or the tasks it spawns record is exported in turn.
    fn export(&mut self, batch: &Batch) -> impl Future<Output = ()>;

    /// How often to call [`export_metrics`](Self::export_metrics), `None` for
    /// never. Asked once.
    fn metrics_every(&self) -> Option<Duration> {
        None
    }

    /// Called at that interval, and a last time as the runtime stops: what the
    /// worker counted is [`metrics::read`](crate::metrics::read). Never while
    /// [`export`](Self::export) runs, which delays it.
    fn export_metrics(&mut self) -> impl Future<Output = ()> {
        async {}
    }
}
