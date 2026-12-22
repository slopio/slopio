//! Where the numbers are, or nothing without the `tracing` feature.

#[cfg(not(feature = "tracing"))]
use std::marker::PhantomData;

/// One cell per series.
#[cfg(feature = "tracing")]
pub(super) struct Cells<T, const N: usize>([T; N]);

/// Holds nothing, so that what is recorded has nowhere to go and is compiled out.
#[cfg(not(feature = "tracing"))]
pub(super) struct Cells<T, const N: usize>(PhantomData<fn(T)>);

#[cfg(feature = "tracing")]
impl<T, const N: usize> Cells<T, N> {
    pub const fn new(cells: [T; N]) -> Self {
        Self(cells)
    }

    /// Always one, with the feature.
    #[inline]
    pub fn get(&self, series: usize) -> Option<&T> {
        Some(&self.0[series])
    }
}

#[cfg(not(feature = "tracing"))]
impl<T, const N: usize> Cells<T, N> {
    pub const fn new(cells: [T; N]) -> Self {
        // Dropping is not for a `const fn`, and these hold nothing yet.
        std::mem::forget(cells);
        Self(PhantomData)
    }

    #[inline]
    pub fn get(&self, _series: usize) -> Option<&T> {
        None
    }
}
