use std::cell::RefCell;
use std::fmt;
use std::rc::Rc;

/// A component's current state, swapped whole by a reload.
///
/// Code that uses it takes a snapshot with [`get`](Self::get) at the start of
/// a unit of work and keeps it to the end: a request sees one generation, and
/// the previous one is freed when the last request holding it finishes.
///
/// Hold the component (`Rc<Db>`) in long-lived code, never a snapshot: a
/// snapshot kept forever never sees a reload.
pub struct Live<T> {
    current: RefCell<Rc<T>>,
}

impl<T> Live<T> {
    pub fn new(value: T) -> Self {
        Self {
            current: RefCell::new(Rc::new(value)),
        }
    }

    /// The current state. A clone of an `Rc`, so no borrow is held: a commit
    /// while the caller awaits cannot conflict with it.
    pub fn get(&self) -> Rc<T> {
        self.current.borrow().clone()
    }

    /// Put `next` in place, from a [`Commit`](crate::Commit); returns the
    /// state it replaced.
    pub fn replace(&self, next: Rc<T>) -> Rc<T> {
        std::mem::replace(&mut *self.current.borrow_mut(), next)
    }
}

impl<T: fmt::Debug> fmt::Debug for Live<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Live").field(&self.get()).finish()
    }
}
