#[path = "../bench/emit_bench.rs"]
mod emit_bench;

use std::hint::black_box;
use std::time::Instant;

fn main() {
    let iterations = 1_000;
    let start = Instant::now();
    let bytes = black_box(emit_bench::run_emit_iterations(iterations));
    let elapsed = start.elapsed();
    let ns_per_op = elapsed.as_nanos() / iterations as u128;
    println!(
        "emit_bench: {iterations} iterations in {elapsed:?} ({ns_per_op} ns/op, {bytes} bytes)"
    );
}
