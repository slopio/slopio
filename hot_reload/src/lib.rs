//! Reload a worker's configuration on a signal, all or nothing.
//!
//! Every worker of a slopio topology reloads its own copy: the signal reaches
//! each worker's ring, and each one reads the configuration and rebuilds its
//! components on its own thread, so everything it builds stays in its local
//! memory. There is no leader and nothing shared.
//!
//! A reload has two halves:
//!
//! - **Prepare**, async: each component ([`Reload`]) does the I/O its new
//!   settings need, opens connections, reads certificates, and builds its new
//!   state, without changing anything live. It returns a [`Commit`].
//! - **Commit**, sync: once every component has prepared, every commit runs,
//!   one after another with no `.await` in between. If any one failed, none
//!   runs and the worker keeps its current configuration.
//!
//! A component keeps its live state in a [`Live`], and the code that uses it
//! takes a snapshot per unit of work (`live.get()` at the start of a request),
//! so one request sees one configuration from start to end.
//!
//! ```rust,ignore
//! topology.signals(&[Signal::Hup]);
//! topology.per_core::<R, _, _>(options, |_ctx| async move {
//!     let hups = signals();                              // before anything else
//!     let config = load_config("app.toml").await?;       // on this worker
//!     let db = Rc::new(Db::connect(&config.db).await?);
//!     let http = Rc::new(Http::bind(&config.http)?);
//!
//!     let mut reloader = Reloader::<AppConfig>::new();
//!     reloader.part("db", &db, |c| c.db.clone());
//!     reloader.part("http", &http, |c| c.http.clone());
//!
//!     let hot = HotReload::new(reloader, || load_config("app.toml"));
//!     spawn(hot.run(hups));                               // SIGHUP → reload_all
//!     serve(db, http).await
//! });
//! ```
//!
//! [`HotReload::run`] is the state machine: idle until `SIGHUP`, then
//! loading, then preparing, then back to idle on the next generation or on
//! the same one if anything failed. A `SIGHUP` during a reload asks for
//! exactly one more after it; `SIGTERM` or `SIGINT` drops the reload in
//! progress, which applies nothing, and stops.

mod error;
mod hot_reload;
mod join;
mod live;
mod reload;
mod reloader;

pub use error::{PartError, ReloadError};
pub use hot_reload::{HotReload, State, Status};
pub use live::Live;
pub use reload::{BoxError, Commit, Prepared, Reload, commit};
pub use reloader::Reloader;
