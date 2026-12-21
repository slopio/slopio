//! How verbose spans and events are, settled at compile time.

/// Verbosity level for span/event filtering. `Off` disables everything.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
#[repr(u8)]
pub enum Level {
    Off = 0,
    Error = 1,
    Warn = 2,
    Info = 3,
    Debug = 4,
    Trace = 5,
}

impl Level {
    pub const fn as_str(self) -> &'static str {
        match self {
            Level::Off => "OFF",
            Level::Error => "ERROR",
            Level::Warn => "WARN",
            Level::Info => "INFO",
            Level::Debug => "DEBUG",
            Level::Trace => "TRACE",
        }
    }
}

/// Maximum verbosity emitted, chosen at compile time by Cargo features.
///
/// Resolution order:
/// 1. `up_to_*` features (apply to both debug and release).
/// 2. `up_to_*_in_release` features (apply only when `!debug_assertions`).
/// 3. Default: `Trace` in debug, `Info` in release, where spans are: an error
///    recorded in a span that was compiled out would be exported without it.
///
/// `Off` without the `tracing` feature.
pub const STATIC_MAX_LEVEL: Level = {
    if cfg!(not(feature = "tracing")) || cfg!(feature = "up_to_off") {
        Level::Off
    } else if cfg!(feature = "up_to_error") {
        Level::Error
    } else if cfg!(feature = "up_to_warn") {
        Level::Warn
    } else if cfg!(feature = "up_to_info") {
        Level::Info
    } else if cfg!(feature = "up_to_debug") {
        Level::Debug
    } else if cfg!(feature = "up_to_trace") {
        Level::Trace
    } else if cfg!(all(not(debug_assertions), feature = "up_to_off_in_release")) {
        Level::Off
    } else if cfg!(all(
        not(debug_assertions),
        feature = "up_to_error_in_release"
    )) {
        Level::Error
    } else if cfg!(all(
        not(debug_assertions),
        feature = "up_to_warn_in_release"
    )) {
        Level::Warn
    } else if cfg!(all(
        not(debug_assertions),
        feature = "up_to_info_in_release"
    )) {
        Level::Info
    } else if cfg!(all(
        not(debug_assertions),
        feature = "up_to_debug_in_release"
    )) {
        Level::Debug
    } else if cfg!(all(
        not(debug_assertions),
        feature = "up_to_trace_in_release"
    )) {
        Level::Trace
    } else if cfg!(not(debug_assertions)) {
        Level::Info
    } else {
        Level::Trace
    }
};

/// `true` iff `level` is enabled at compile time. Const-foldable when `level`
/// is a constant expression — call sites that fail this check are eliminated
/// entirely by the optimiser.
pub const fn level_enabled(level: Level) -> bool {
    (level as u8) <= (STATIC_MAX_LEVEL as u8)
}
