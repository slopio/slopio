//! Logging and span macros.
//!
//! Each macro checks [`crate::tracing::level_enabled`] at the expansion site.
//! Because `level_enabled` is a `const fn` and `STATIC_MAX_LEVEL` is a
//! compile-time constant, the check folds to `true` or `false` whenever the
//! macro is called with a constant `Level`. Statically-disabled call sites are
//! eliminated entirely by the optimiser — no allocation, no `format_args!`
//! evaluation, no thread-local lookup.

/// Emit an event at `$lvl` on the current span, or on its own without one.
///
/// ```ignore
/// event!(Level::Info, "user logged in");
/// event!(Level::Debug, "query took {} ms", elapsed);
/// ```
#[macro_export]
macro_rules! event {
    ($lvl:expr, $($arg:tt)+) => {{
        if $crate::tracing::level_enabled($lvl) {
            $crate::tracing::event($lvl, ::core::format_args!($($arg)+));
        }
    }};
}

#[macro_export]
macro_rules! error {
    ($($arg:tt)*) => { $crate::event!($crate::tracing::Level::Error, $($arg)*) };
}

#[macro_export]
macro_rules! warn {
    ($($arg:tt)*) => { $crate::event!($crate::tracing::Level::Warn, $($arg)*) };
}

#[macro_export]
macro_rules! info {
    ($($arg:tt)*) => { $crate::event!($crate::tracing::Level::Info, $($arg)*) };
}

#[macro_export]
macro_rules! debug {
    ($($arg:tt)*) => { $crate::event!($crate::tracing::Level::Debug, $($arg)*) };
}

#[macro_export]
macro_rules! trace {
    ($($arg:tt)*) => { $crate::event!($crate::tracing::Level::Trace, $($arg)*) };
}

/// Open a [`Span`](crate::tracing::Span) at `$lvl` under the current one.
///
/// Holding it does not make it current: run code in it.
///
/// ```ignore
/// handle(stream).instrument(span!(Level::Info, "handle_request")).await;
/// span!(Level::Debug, "parse").in_scope(|| parse(bytes));
/// ```
#[macro_export]
macro_rules! span {
    ($lvl:expr, $name:expr $(,)?) => {{
        if $crate::tracing::level_enabled($lvl) {
            $crate::tracing::Span::new($name, $lvl)
        } else {
            $crate::tracing::Span::disabled()
        }
    }};
}

#[macro_export]
macro_rules! error_span {
    ($name:expr) => {
        $crate::span!($crate::tracing::Level::Error, $name)
    };
}

#[macro_export]
macro_rules! warn_span {
    ($name:expr) => {
        $crate::span!($crate::tracing::Level::Warn, $name)
    };
}

#[macro_export]
macro_rules! info_span {
    ($name:expr) => {
        $crate::span!($crate::tracing::Level::Info, $name)
    };
}

#[macro_export]
macro_rules! debug_span {
    ($name:expr) => {
        $crate::span!($crate::tracing::Level::Debug, $name)
    };
}

#[macro_export]
macro_rules! trace_span {
    ($name:expr) => {
        $crate::span!($crate::tracing::Level::Trace, $name)
    };
}
