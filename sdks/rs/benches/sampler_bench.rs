#[path = "../bench/sampler_bench.rs"]
mod sampler_bench;

use std::hint::black_box;
use std::time::Instant;

fn main() {
    let iterations = 1_000;
    let start = Instant::now();
    let mut bytes = 0;
    for _ in 0..iterations {
        bytes += black_box(sampler_bench::sample_error_once()).len();
    }
    let elapsed = start.elapsed();
    let ns_per_op = elapsed.as_nanos() / iterations as u128;
    println!(
        "sampler_bench: {iterations} iterations in {elapsed:?} ({ns_per_op} ns/op, {bytes} bytes)"
    );
}
