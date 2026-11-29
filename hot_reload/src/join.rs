use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::{BoxError, Commit, Prepared};

/// Every prepare at once, in place: polled by whoever awaits this, so
/// dropping it drops them all. Spawning them instead would leave them running
/// after a reload is abandoned.
pub(crate) struct JoinAll {
    slots: Vec<Slot>,
}

enum Slot {
    Running(Prepared),
    Done(Result<Commit, BoxError>),
    Taken,
}

impl JoinAll {
    pub(crate) fn new(prepares: Vec<Prepared>) -> Self {
        Self {
            slots: prepares.into_iter().map(Slot::Running).collect(),
        }
    }
}

impl Future for JoinAll {
    /// One result per prepare, in the order given.
    type Output = Vec<Result<Commit, BoxError>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut running = false;
        for slot in &mut this.slots {
            if let Slot::Running(prepare) = slot {
                match prepare.as_mut().poll(cx) {
                    Poll::Ready(result) => *slot = Slot::Done(result),
                    Poll::Pending => running = true,
                }
            }
        }
        if running {
            return Poll::Pending;
        }
        Poll::Ready(
            this.slots
                .iter_mut()
                .map(|slot| match std::mem::replace(slot, Slot::Taken) {
                    Slot::Done(result) => result,
                    _ => unreachable!("every slot is done"),
                })
                .collect(),
        )
    }
}
