//! Numbers followed over time: counters, gauges and histograms, one set per
//! worker.
//!
//! [`metrics!`](crate::metrics!) declares a struct of them and the static that
//! reaches this thread's own. A label is an enum, declared with
//! [`label!`](crate::label!): all the series there can be are known at compile
//! time, so a metric is an array, and counting is an addition in it. There is
//! nothing to hash, to lock, or to bound at run time.
//!
//! ```
//! slopio::label! {
//!     pub enum Route { Users = "/users/{id}", Orders = "/orders" }
//! }
//! slopio::label! {
//!     pub enum Outcome { Served = "served", Failed = "failed" }
//! }
//! slopio::metrics! {
//!     pub static HTTP: HttpMetrics {
//!         requests: Counter["http.route": Route, outcome: Outcome] = "http.server.requests",
//!         open: Gauge = "http.server.connections",
//!     }
//! }
//!
//! HTTP.open.add(1);
//! HTTP.requests.add(1, Route::Users, Outcome::Served);
//! assert_eq!(
//!     slopio::metrics::current().to_string(),
//!     "http.server.requests{http.route=\"/users/{id}\",outcome=\"served\"} 1\n\
//!      http.server.connections 1\n"
//! );
//! ```
//!
//! What a label takes is checked:
//!
//! ```compile_fail,E0308
//! slopio::label!(enum Route { Users = "users" });
//! slopio::metrics! {
//!     static HTTP: HttpMetrics { requests: Counter[route: Route] = "requests" }
//! }
//! HTTP.requests.add(1, "/users/42");
//! ```
//!
//! A worker's struct is made when it first uses it, and lives as long as the
//! process: that is what lets a plain reference to it be handed out.

#![forbid(unsafe_code)]

mod histogram;
mod instrument;
mod label;
mod macros;
mod read;
#[cfg(test)]
mod tests;

pub use histogram::{Distribution, Histogram};
pub use instrument::{Counter, Gauge, MAX_SERIES};
pub use label::{Label, Labels};
pub use read::{Current, Metric, Point, Value, current, read};

#[doc(hidden)]
pub mod private {
    pub use super::label::distinct;
    pub use super::read::{Group, Instrument, Local, register};
}
