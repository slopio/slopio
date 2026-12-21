/// What a worker runs its root future in: a span collector under `tracing`,
/// built on the worker by a factory; nothing otherwise.
pub trait Telemetry {
    fn run<F: Future>(&self, root: F) -> impl Future<Output = F::Output>;
}

#[cfg(feature = "tracing")]
impl<C: crate::tracing::Collector + 'static, M: Fn() -> C> Telemetry for M {
    async fn run<F: Future>(&self, root: F) -> F::Output {
        crate::tracing::traced(self(), root).await
    }
}

#[cfg(not(feature = "tracing"))]
impl Telemetry for () {
    fn run<F: Future>(&self, root: F) -> impl Future<Output = F::Output> {
        root
    }
}

#[cfg(feature = "tracing")]
pub type DefaultTelemetry = fn() -> crate::tracing::ConsoleCollector;
#[cfg(not(feature = "tracing"))]
pub type DefaultTelemetry = ();

#[cfg(feature = "tracing")]
pub const DEFAULT_TELEMETRY: DefaultTelemetry = || crate::tracing::ConsoleCollector;
#[cfg(not(feature = "tracing"))]
pub const DEFAULT_TELEMETRY: DefaultTelemetry = ();
