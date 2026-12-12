from __future__ import annotations

import loza


def main() -> None:
    sink = loza.MemorySink()
    logger = loza.new(
        loza.test("custom-schema-example")
        .with_schema(loza.FlatSchema())
        .with_sink(sink)
    )

    ctx = logger.start_event(
        loza.Params(
            event="order.created",
            kind="http",
            method="POST",
            path="/orders",
            service="custom-schema-example",
        )
    )
    logger.enrich(
        ctx,
        loza.String("order.id", "ord_123"),
        loza.Int("order.amount_cents", 4999),
        loza.String("payment.provider", "stripe"),
    )
    logger.finish(ctx, "success", loza.Int("status_code", 201))
    logger.emit(ctx)

    if not sink.events:
        raise RuntimeError("expected at least one emitted LOZA event")

    print(sink.events[-1])
    logger.shutdown()


if __name__ == "__main__":
    main()
