//! What tells the series of a metric apart.

/// The values a label takes, all known in advance: see
/// [`label!`](crate::label!).
pub trait Label: Copy + 'static {
    const VALUES: &'static [&'static str];

    /// The position in [`VALUES`](Self::VALUES) of this one.
    fn index(self) -> usize;
}

/// The labels of one metric: a tuple of up to four, `()` for none.
///
/// Its series are numbered with the last label varying fastest.
pub trait Labels: 'static {
    /// How many labels there are.
    const LABELS: usize;
    /// How many series they make.
    const SERIES: usize;

    /// The value the label at `position` has in a series.
    fn value(series: usize, position: usize) -> &'static str;
}

macro_rules! labels {
    ($count:literal $($label:ident)*) => {
        impl<$($label: Label),*> Labels for ($($label,)*) {
            const LABELS: usize = $count;
            const SERIES: usize = 1 $(* $label::VALUES.len())*;

            fn value(series: usize, position: usize) -> &'static str {
                let values: [&[&str]; $count] = [$($label::VALUES),*];
                let faster: usize = values[position + 1..].iter().map(|v| v.len()).product();
                values[position][series / faster % values[position].len()]
            }
        }
    };
}

labels!(0);
labels!(1 A);
labels!(2 A B);
labels!(3 A B C);
labels!(4 A B C D);

/// The number of a series, as [`Labels`] has them.
macro_rules! series {
    ($($label:ident $arg:ident)*) => {{
        let series = 0;
        $(let series = series * $label::VALUES.len() + $arg.index();)*
        series
    }};
}

pub(super) use series;

/// Whether no two are the same, for the macros to check as they compile.
pub const fn distinct(texts: &[&str]) -> bool {
    const fn same(a: &[u8], b: &[u8]) -> bool {
        if a.len() != b.len() {
            return false;
        }
        let mut i = 0;
        while i < a.len() {
            if a[i] != b[i] {
                return false;
            }
            i += 1;
        }
        true
    }

    let mut i = 0;
    while i < texts.len() {
        let mut j = i + 1;
        while j < texts.len() {
            if same(texts[i].as_bytes(), texts[j].as_bytes()) {
                return false;
            }
            j += 1;
        }
        i += 1;
    }
    true
}
