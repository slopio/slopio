use std::time::Duration;

use super::*;

crate::label! {
    enum Method { Get = "GET", Post = "POST", Other = "other" }
}
crate::label! {
    enum Outcome { Served = "served", Failed = "failed" }
}
crate::label! {
    enum Zone { A = "a", B = "b", C = "c", D = "d", E = "e" }
}

crate::metrics! {
    static HTTP: HttpMetrics {
        requests: Counter[method: Method, "http.outcome": Outcome] = "requests",
        open: Gauge = "open",
        free: Gauge[zone: Zone] = "free",
        latency: Histogram[outcome: Outcome] = "latency",
    }
}

crate::metrics! {
    static MOVES: Moves {
        moves: Counter[from: Zone, to: Zone, method: Method, outcome: Outcome] = "moves",
    }
}

const METHODS: [Method; 3] = [Method::Get, Method::Post, Method::Other];
const OUTCOMES: [Outcome; 2] = [Outcome::Served, Outcome::Failed];
const ZONES: [Zone; 5] = [Zone::A, Zone::B, Zone::C, Zone::D, Zone::E];

#[test]
fn what_was_counted_reads_back_and_nothing_else() {
    assert_eq!(current().to_string(), "");
    HTTP.requests.add(2, Method::Post, Outcome::Failed);
    HTTP.requests.add(1, Method::Get, Outcome::Served);
    HTTP.requests.add(1, Method::Post, Outcome::Failed);
    HTTP.open.add(1);
    HTTP.open.add(-1);
    HTTP.free.set(7, Zone::C);
    HTTP.free.set(-2, Zone::C);
    HTTP.latency.record(Duration::from_secs(1), Outcome::Failed);
    HTTP.latency
        .record(Duration::from_millis(13), Outcome::Failed);
    assert_eq!(
        current().to_string(),
        "requests{method=\"GET\",http.outcome=\"served\"} 1\n\
         requests{method=\"POST\",http.outcome=\"failed\"} 3\n\
         open 0\n\
         free{zone=\"c\"} -2\n\
         latency{outcome=\"failed\"} count=2 sum=1.013s p50<13.139ms p95<1.189s p99<1.189s\n"
    );
}

/// Each combination has a series of its own, read back under its own values.
#[test]
fn no_two_combinations_share_a_series() {
    let mut n = 0;
    let mut expected = Vec::new();
    for from in ZONES {
        for to in ZONES {
            for method in METHODS {
                for outcome in OUTCOMES {
                    n += 1;
                    MOVES.moves.add(n, from, to, method, outcome);
                    let values = [
                        Zone::VALUES[from.index()],
                        Zone::VALUES[to.index()],
                        Method::VALUES[method.index()],
                        Outcome::VALUES[outcome.index()],
                    ];
                    expected.push((n, values.to_vec()));
                }
            }
        }
    }
    let mut seen = Vec::new();
    read(|metric| {
        assert_eq!(metric.name(), "moves");
        for point in metric.points() {
            let (keys, values): (Vec<_>, Vec<_>) = point.labels().unzip();
            assert_eq!(keys, ["from", "to", "method", "outcome"]);
            let Value::Counter(n) = point.value else {
                panic!("{:?}", point.value)
            };
            seen.push((n, values));
        }
    });
    assert_eq!(seen, expected);
}

#[test]
fn each_thread_counts_for_itself() {
    HTTP.open.add(1);
    std::thread::spawn(|| {
        assert_eq!(current().to_string(), "");
        HTTP.open.add(5);
        assert_eq!(current().to_string(), "open 5\n");
    })
    .join()
    .unwrap();
    assert_eq!(current().to_string(), "open 1\n");
}

/// A reader may use metrics of its own, for the first time too.
#[test]
fn reading_can_count() {
    HTTP.open.add(1);
    let mut names = Vec::new();
    read(|metric| {
        MOVES
            .moves
            .add(1, Zone::A, Zone::B, Method::Get, Outcome::Served);
        names.push(metric.name());
    });
    assert_eq!(names, ["requests", "open", "free", "latency", "moves"]);
}

/// Miri has no allocation count.
#[test]
#[cfg(not(miri))]
fn only_the_first_use_allocates() {
    use crate::allocator::count;

    let use_all = || {
        HTTP.requests.add(1, Method::Get, Outcome::Served);
        HTTP.open.add(1);
        HTTP.latency
            .record(Duration::from_millis(3), Outcome::Served);
        let mut points = 0;
        read(|metric| {
            points += metric
                .points()
                .map(|p| 1 + p.labels().count())
                .sum::<usize>()
        });
        points
    };
    use_all();
    let before = count::get();
    (0..100).for_each(|_| assert_eq!(use_all(), 6));
    assert_eq!(count::get(), before);
}

/// Run with `--release --ignored --nocapture`.
#[test]
#[ignore = "a number to compare, not an assertion"]
fn count_cost() {
    use std::hint::black_box;
    const TIMES: u32 = 50_000_000;
    HTTP.open.add(0);
    let started = std::time::Instant::now();
    for i in 0..TIMES {
        let method = METHODS[black_box(i as usize) % 3];
        HTTP.requests.add(1, method, black_box(Outcome::Served));
    }
    println!(
        "counter, 2 labels: {:.2} ns",
        started.elapsed().as_nanos() as f64 / f64::from(TIMES)
    );
    let started = std::time::Instant::now();
    for i in 0..TIMES {
        let took = Duration::from_nanos(black_box(u64::from(i)) * 100);
        HTTP.latency.record(took, black_box(Outcome::Served));
    }
    println!(
        "histogram, 1 label: {:.2} ns",
        started.elapsed().as_nanos() as f64 / f64::from(TIMES)
    );
    let started = std::time::Instant::now();
    for i in 0..TIMES {
        black_box(METHODS[black_box(i as usize) % 3]);
        black_box(Outcome::Served);
    }
    println!(
        "the loop alone:    {:.2} ns",
        started.elapsed().as_nanos() as f64 / f64::from(TIMES)
    );
}
