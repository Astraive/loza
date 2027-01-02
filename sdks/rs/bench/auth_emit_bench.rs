use loza::{Config, Params};
use std::time::Instant;

/// Run N emit iterations with auth configured. Returns (iterations, elapsed_ns, bytes_emitted).
pub fn run_auth_emit_iterations(iterations: usize) -> (usize, u128, usize) {
    let sink = loza::MemorySink();
    let logger = loza::try_new_logger(
        Config::test("bench")
            .with_sink(sink)
            .with_api_key("lz_sec_live_kBenchKey_bench_secret_value"),
    )
    .expect("config");

    let mut bytes = 0;
    let start = Instant::now();
    for _ in 0..iterations {
        let mut ctx = logger.start_event(Params::new("bench.auth.emit"));
        let _ = logger.finish(&mut ctx, "success");
        if let Ok(encoded) = logger.emit(&ctx) {
            bytes += encoded.len();
        }
    }
    let elapsed = start.elapsed().as_nanos();
    (iterations, elapsed, bytes)
}

/// Run N emit iterations with auth + enriched attributes. Returns (iterations, elapsed_ns, bytes_emitted).
pub fn run_auth_emit_enriched_iterations(iterations: usize) -> (usize, u128, usize) {
    let sink = loza::MemorySink();
    let logger = loza::try_new_logger(
        Config::test("bench")
            .with_sink(sink)
            .with_api_key("lz_sec_live_kBenchKey_bench_secret_value"),
    )
    .expect("config");

    let mut bytes = 0;
    let start = Instant::now();
    for _ in 0..iterations {
        let mut ctx = logger.start_event(Params::new("bench.auth.attrs"));
        logger.append(&mut ctx, loza::String("http.method", "POST"));
        logger.append(&mut ctx, loza::String("http.path", "/api/payments"));
        logger.append(&mut ctx, loza::Int("http.status", 200));
        logger.append(&mut ctx, loza::Float64("payment.amount", 99.99));
        logger.append(&mut ctx, loza::Bool("payment.success", true));
        let _ = logger.finish(&mut ctx, "success");
        if let Ok(encoded) = logger.emit(&ctx) {
            bytes += encoded.len();
        }
    }
    let elapsed = start.elapsed().as_nanos();
    (iterations, elapsed, bytes)
}

/// Run N emit iterations without auth (baseline). Returns (iterations, elapsed_ns, bytes_emitted).
pub fn run_no_auth_emit_iterations(iterations: usize) -> (usize, u128, usize) {
    let sink = loza::MemorySink();
    let logger = loza::try_new_logger(Config::test("bench").with_sink(sink)).expect("config");

    let mut bytes = 0;
    let start = Instant::now();
    for _ in 0..iterations {
        let mut ctx = logger.start_event(Params::new("bench.baseline"));
        let _ = logger.finish(&mut ctx, "success");
        if let Ok(encoded) = logger.emit(&ctx) {
            bytes += encoded.len();
        }
    }
    let elapsed = start.elapsed().as_nanos();
    (iterations, elapsed, bytes)
}
