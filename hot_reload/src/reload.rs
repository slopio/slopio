use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

/// Any error a component or a loader reports. Not `Send`: a reload never
/// leaves its worker.
pub type BoxError = Box<dyn std::error::Error>;

/// The second half of a component's reload: swap the state it prepared in.
/// Runs with no `.await` between it and the other components' commits.
pub type Commit = Box<dyn FnOnce()>;

/// The first half of a component's reload, as returned by
/// [`Reload::prepare`]: owns everything it uses, so it borrows nothing from
/// the component or the configuration.
pub type Prepared = Pin<Box<dyn Future<Output = Result<Commit, BoxError>>>>;

/// A component whose settings can change while the worker runs.
///
/// ```rust,ignore
/// impl Reload for Db {
///     type Settings = DbSettings;
///     fn prepare(self: Rc<Self>, new: DbSettings) -> Prepared {
///         Box::pin(async move {
///             let pool = Pool::connect(&new).await?;      // the I/O, nothing live touched
///             Ok(commit(move || { self.pool.replace(Rc::new(pool)); }))
///         })
///     }
/// }
/// ```
pub trait Reload: 'static {
    /// This component's section of the configuration.
    type Settings: 'static;

    /// Do the I/O `new` needs and build the new state, then return the swap
    /// as a [`Commit`].
    ///
    /// Must change nothing live: another component may fail after this one
    /// succeeded, and then the commit is dropped without running. A change
    /// the component cannot apply while running, a listen address for
    /// instance, is an error here.
    ///
    /// Dropped without completing when the reload is abandoned, on `SIGTERM`
    /// for instance, so whatever it holds must clean up on drop.
    fn prepare(self: Rc<Self>, new: Self::Settings) -> Prepared;
}

/// A [`Commit`] from a closure.
pub fn commit(f: impl FnOnce() + 'static) -> Commit {
    Box::new(f)
}
