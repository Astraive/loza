from __future__ import annotations

import logging
import loza
from loza.integrations.logging import LozaHandler


def main() -> None:
    sink = loza.MemorySink()
    loza.configure(loza.test("logging-bridge-example").with_sink(sink))

    handler = LozaHandler(level=logging.INFO)
    py_logger = logging.getLogger("loza.example.logging_bridge")
    py_logger.setLevel(logging.INFO)
    py_logger.propagate = False
    py_logger.addHandler(handler)

    try:
        py_logger.info("payment authorized", extra={"order_id": "ord_123"})

        ctx = loza.start_event(
            loza.Params(
                event="payment.capture",
                kind="job",
                service="logging-bridge-example",
            )
        )
        loza.enrich(ctx, loza.String("order.id", "ord_123"), loza.String("payment.provider", "stripe"))
        loza.finish(ctx, "success")
        loza.emit(ctx)
    finally:
        py_logger.removeHandler(handler)

    if not sink.events:
        raise RuntimeError("expected at least one emitted LOZA event")

    for event in sink.events:
        print(event)
    loza.shutdown()


if __name__ == "__main__":
    main()
