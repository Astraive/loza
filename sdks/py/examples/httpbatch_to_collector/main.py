from __future__ import annotations

import os
import loza


def main() -> None:
    collector_url = os.getenv("LOZA_COLLECTOR_URL", "").strip()
    endpoint = collector_url or "http://127.0.0.1:9308/events"
    api_key = os.getenv("LOZA_API_KEY", "")

    # Always validate the HTTPBatchSink configuration; send over HTTP only when
    # LOZA_COLLECTOR_URL is explicitly set, otherwise use MemorySink for offline dry-run.
    http_sink = loza.HTTPBatchSink(endpoint, api_key=api_key, service="httpbatch-example")
    memory_sink = loza.MemorySink()
    active_sink = http_sink if collector_url else memory_sink

    logger = loza.new(loza.test("httpbatch-example").with_sink(active_sink))
    ctx = logger.start_event(
        loza.Params(
            event="checkout.completed",
            kind="http",
            method="POST",
            path="/checkout",
            service="httpbatch-example",
        )
    )
    logger.enrich(
        ctx,
        loza.String("order.id", "ord_123"),
        loza.Int("order.amount_cents", 4999),
    )
    logger.finish(ctx, "success", loza.Int("status_code", 200))
    emitted = logger.emit(ctx)

    if collector_url:
        print(emitted)
    else:
        if not memory_sink.events:
            raise RuntimeError("expected at least one emitted LOZA event")
        print(memory_sink.events[-1])

    logger.shutdown()


if __name__ == "__main__":
    main()
