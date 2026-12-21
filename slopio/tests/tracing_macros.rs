//! The tracing macros expand and obey compile-time level gating, with the
//! `tracing` feature and without it.

use slopio::tracing::{Level, STATIC_MAX_LEVEL, level_enabled};

#[test]
fn level_enabled_is_const() {
    // Const-evaluable in const context — proves it's a const fn.
    const ERROR_ENABLED: bool = level_enabled(Level::Error);
    assert_eq!(ERROR_ENABLED, STATIC_MAX_LEVEL >= Level::Error);
}

#[test]
#[cfg(not(any(
    feature = "up_to_off",
    feature = "up_to_error",
    feature = "up_to_warn",
    feature = "up_to_info",
    feature = "up_to_debug",
    feature = "up_to_trace",
)))]
fn default_level_matches_build_profile() {
    let expected = if cfg!(not(feature = "tracing")) {
        Level::Off
    } else if cfg!(debug_assertions) {
        Level::Trace
    } else {
        Level::Info
    };
    assert_eq!(STATIC_MAX_LEVEL, expected);
}

#[test]
fn macros_expand_without_a_collector() {
    // Outside a runtime and with nothing to export to: discarded.
    slopio::error!("static error");
    slopio::warn!("static warn");
    slopio::info!("static info");
    slopio::debug!("static debug");
    slopio::trace!("static trace");

    let x = 42;
    slopio::info!("formatted {} value", x);
    slopio::debug!("multi {} args {}", x, "ok");

    let span = slopio::info_span!("test_span");
    span.in_scope(|| slopio::error!("inside"));
    drop(slopio::span!(Level::Info, "nested"));
}

/// A message is not even formatted without the feature.
#[test]
#[cfg(not(feature = "tracing"))]
fn nothing_is_evaluated_without_the_feature() {
    fn never() -> u32 {
        unreachable!()
    }
    slopio::error!("{}", never());
    assert!(slopio::error_span!("s").context().is_none());
}
