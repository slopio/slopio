use std::rc::Rc;

use crate::join::JoinAll;
use crate::{PartError, Prepared, Reload, ReloadError};

/// The components of a worker that reload, each with the section of the
/// configuration `C` it takes.
pub struct Reloader<C> {
    parts: Vec<Part<C>>,
}

struct Part<C> {
    name: &'static str,
    prepare: Box<dyn Fn(&C) -> Prepared>,
}

impl<C: 'static> Default for Reloader<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: 'static> Reloader<C> {
    pub fn new() -> Self {
        Self { parts: Vec::new() }
    }

    /// Reload `target` with the section `section` picks out of each new
    /// configuration. `name` is what errors call it; panics if it is taken.
    ///
    /// `section` is a plain `fn`, so handing a component another one's
    /// section does not compile.
    pub fn part<R: Reload>(
        &mut self,
        name: &'static str,
        target: &Rc<R>,
        section: fn(&C) -> R::Settings,
    ) -> &mut Self {
        assert!(
            self.parts.iter().all(|p| p.name != name),
            "a part named {name:?} is already registered"
        );
        let target = target.clone();
        self.parts.push(Part {
            name,
            prepare: Box::new(move |config| target.clone().prepare(section(config))),
        });
        self
    }

    /// The registered names, in order.
    pub fn names(&self) -> impl Iterator<Item = &'static str> + '_ {
        self.parts.iter().map(|p| p.name)
    }

    /// Prepare every component with its section of `config`, all at once, and
    /// wait for all of them. If every one succeeded, run every commit, with no
    /// `.await` in between; otherwise drop them all and change nothing.
    ///
    /// Waits for every component even after one failed, to report all
    /// refusals. Dropping the returned future drops every prepare still
    /// running, which applies nothing.
    pub async fn reload_all(&self, config: &C) -> Result<(), ReloadError> {
        // Each prepare owns its section: nothing borrows `config` past here.
        let prepares = self.parts.iter().map(|p| (p.prepare)(config)).collect();
        let results = JoinAll::new(prepares).await;

        let mut commits = Vec::with_capacity(results.len());
        let mut failed = Vec::new();
        for (part, result) in self.parts.iter().zip(results) {
            match result {
                Ok(commit) => commits.push(commit),
                Err(error) => failed.push(PartError {
                    part: part.name,
                    error,
                }),
            }
        }
        if !failed.is_empty() {
            return Err(ReloadError::Parts(failed));
        }
        for commit in commits {
            commit();
        }
        Ok(())
    }
}
