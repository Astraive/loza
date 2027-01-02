#[path = "../bench/auth_emit_bench.rs"]
mod auth_emit_bench;

use std::hint::black_box;

fn main() {
    let iterations = 1_000;
    let (n, elapsed_ns, bytes) = black_box(auth_emit_bench::run_auth_emit_iterations(iterations));
    println!(
        "auth_emit_bench (auth): {n} iterations in {elapsed_ns} ns ({} ns/op, {bytes} bytes)",
        elapsed_ns / n as u128
    );

    let (n, elapsed_ns, bytes) = black_box(auth_emit_bench::run_auth_emit_enriched_iterations(
        iterations,
    ));
    println!(
        "auth_emit_bench (auth+enriched): {n} iterations in {elapsed_ns} ns ({} ns/op, {bytes} bytes)",
        elapsed_ns / n as u128
    );

    let (n, elapsed_ns, bytes) =
        black_box(auth_emit_bench::run_no_auth_emit_iterations(iterations));
    println!(
        "auth_emit_bench (baseline): {n} iterations in {elapsed_ns} ns ({} ns/op, {bytes} bytes)",
        elapsed_ns / n as u128
    );
}
