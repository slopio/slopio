/// Declare the values of a label: an enum, and the text each is sent as.
///
/// ```
/// slopio::label! {
///     /// How a request ended.
///     pub enum Outcome { Served = "served", Failed = "failed" }
/// }
/// ```
///
/// Two values cannot read the same:
///
/// ```compile_fail,E0080
/// slopio::label!(enum Outcome { Served = "ok", Cached = "ok" });
/// ```
#[macro_export]
macro_rules! label {
    ($(#[$meta:meta])* $vis:vis enum $name:ident {
        $($(#[$value_meta:meta])* $value:ident = $text:literal),+ $(,)?
    }) => {
        $(#[$meta])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        $vis enum $name { $($(#[$value_meta])* $value),+ }

        impl $crate::metrics::Label for $name {
            const VALUES: &'static [&'static str] = &[$($text),+];

            #[inline]
            fn index(self) -> usize {
                self as usize
            }
        }

        const _: () = assert!(
            $crate::metrics::private::distinct(<$name as $crate::metrics::Label>::VALUES),
            "two values of the label have the same text"
        );
    };
}

/// Declare metrics: a struct each worker has its own of, and the static that
/// reaches it. See the [module](mod@crate::metrics).
///
/// Each is a `Counter`, a `Gauge` or a `Histogram`, with up to four labels in brackets, whose
/// keys are names, or strings for those with a dot. Their values multiply:
///
/// ```compile_fail,E0080
/// slopio::label!(enum Digit {
///     D0 = "0", D1 = "1", D2 = "2", D3 = "3", D4 = "4", D5 = "5", D6 = "6", D7 = "7", D8 = "8",
/// });
/// slopio::metrics! {
///     static M: Many {
///         // 9 * 9 * 9 * 9 is over `MAX_SERIES`.
///         all: Counter[a: Digit, b: Digit, c: Digit, d: Digit] = "all",
///     }
/// }
/// ```
#[macro_export]
macro_rules! metrics {
    ($(#[$meta:meta])* $vis:vis static $handle:ident: $group:ident {
        $(
            $(#[$metric_meta:meta])*
            $metric:ident: $kind:ident $([$($key:tt: $label:ty),+ $(,)?])? = $name:literal
        ),+ $(,)?
    }) => {
        $vis struct $group {
            $(
                $(#[$metric_meta])*
                pub $metric: $crate::metrics::$kind<
                    ($($($label,)+)?),
                    { <($($($label,)+)?) as $crate::metrics::Labels>::SERIES },
                >,
            )+
        }

        impl $crate::metrics::private::Group for $group {
            #[inline]
            fn local() -> &'static Self {
                $crate::__local_metrics!($group, $group {
                    $($metric: $crate::metrics::$kind::new(
                        $name,
                        &[$($($crate::metrics!(@key $key)),+)?],
                    ),)+
                })
            }

            fn each(&self, f: &mut dyn FnMut(&dyn $crate::metrics::private::Instrument)) {
                $(f(&self.$metric);)+
            }
        }

        const _: () = assert!(
            $crate::metrics::private::distinct(&[$($name),+]),
            "two metrics have the same name"
        );

        $(#[$meta])*
        $vis static $handle: $crate::metrics::private::Local<$group> =
            $crate::metrics::private::Local::new();
    };
    (@key $key:ident) => { ::std::stringify!($key) };
    (@key $key:literal) => { $key };
}

/// This thread's own struct, made when first asked for.
#[cfg(feature = "tracing")]
#[doc(hidden)]
#[macro_export]
macro_rules! __local_metrics {
    ($group:ident, $new:expr) => {{
        ::std::thread_local! {
            static LOCAL: &'static $group =
                $crate::metrics::private::register(::std::boxed::Box::new(const { $new }));
        }
        LOCAL.with(|local| *local)
    }};
}

/// Holding nothing, one is enough for all threads. Chosen here and not in
/// `metrics!`, where the features would be those of the crate that calls it.
#[cfg(not(feature = "tracing"))]
#[doc(hidden)]
#[macro_export]
macro_rules! __local_metrics {
    ($group:ident, $new:expr) => {
        const { &$new }
    };
}
