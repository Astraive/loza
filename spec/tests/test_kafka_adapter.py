import json
import sys
import unittest
from pathlib import Path

repo_root = Path(__file__).resolve().parents[2]
spec_dir = repo_root / "spec"
sys.path.insert(0, str(spec_dir))

from services.kafka_adapter import KafkaAdapter, KafkaConfig, RetryPolicy


class FakeMessage:
    def __init__(self, value, topic="events", partition=1, offset=9, key=None, error=None):
        self._value = value
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._key = key
        self._error = error

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def key(self):
        return self._key

    def value(self):
        return self._value

    def error(self):
        return self._error


class FakeKafkaError:
    _TRANSPORT = -195
    _INVALID_ARG = -186

    def __init__(self, code, retriable=None):
        self._code = code
        self._retriable = retriable

    def code(self):
        return self._code

    def retriable(self):
        return self._retriable


class RaisingRetriableKafkaError(FakeKafkaError):
    def retriable(self):
        raise RuntimeError("retriable lookup failed")


class FakeKafkaException(Exception):
    def __init__(self, error):
        super().__init__(str(error))
        self.error = error


class FakeProducer:
    def __init__(
        self,
        _config,
        fail_first=0,
        error_on_attempt=None,
        error=None,
        callback_error_on_attempt=None,
        callback_error=None,
    ):
        self.config = dict(_config)
        self.calls = []
        self.fail_first = fail_first
        self.error_on_attempt = error_on_attempt
        self.error = error
        self.callback_error_on_attempt = callback_error_on_attempt
        self.callback_error = callback_error
        self.produce_attempts = 0
        self.flush_calls = []

    def produce(self, topic, value=None, key=None, headers=None, on_delivery=None):
        self.produce_attempts += 1
        if self.produce_attempts == self.error_on_attempt:
            raise self.error
        if self.produce_attempts <= self.fail_first:
            raise RuntimeError("transient-produce-error")
        self.calls.append(
            {"topic": topic, "value": value, "key": key, "headers": headers}
        )
        if on_delivery is not None:
            callback_error = (
                self.callback_error
                if self.produce_attempts == self.callback_error_on_attempt
                else None
            )
            on_delivery(callback_error, object())

    def poll(self, _timeout):
        return None

    def flush(self, _timeout):
        self.flush_calls.append(_timeout)
        return 0


class FakeConsumer:
    def __init__(self, _config, messages=None):
        self.messages = list(messages or [])
        self.subscriptions = []
        self.commits = []
        self.closed = False

    def subscribe(self, topics):
        self.subscriptions = list(topics)

    def poll(self, _timeout):
        if not self.messages:
            return None
        return self.messages.pop(0)

    def commit(self, message=None, asynchronous=False):
        self.commits.append({"message": message, "asynchronous": asynchronous})

    def close(self):
        self.closed = True


class TestKafkaAdapter(unittest.TestCase):
    def test_produce_retries_with_backoff(self):
        producer = FakeProducer({}, fail_first=1)
        consumer = FakeConsumer({})
        sleeps = []

        adapter = KafkaAdapter(
            KafkaConfig(brokers="localhost:9092", topic="events", group_id="g1", dlq_topic="events.dlq"),
            retry_policy=RetryPolicy(max_attempts=3, base_delay_seconds=0.01, max_delay_seconds=0.1, jitter_ratio=0.0),
            producer_cls=lambda _cfg: producer,
            consumer_cls=lambda _cfg: consumer,
            sleep_fn=sleeps.append,
            random_fn=lambda: 0.0,
        )

        adapter.produce({"event_id": "evt-1"})

        self.assertEqual(producer.produce_attempts, 2)
        self.assertEqual(len(producer.calls), 1)
        self.assertEqual(producer.calls[0]["topic"], "events")
        self.assertEqual(sleeps, [0.01])

    def test_permanent_key_error_fails_fast_without_retry(self):
        producer = FakeProducer(
            {},
            error_on_attempt=1,
            error=TypeError("key must be bytes-like"),
        )
        consumer = FakeConsumer({})
        sleeps = []
        adapter = KafkaAdapter(
            KafkaConfig(brokers="localhost:9092", topic="events", group_id="g1", dlq_topic="events.dlq"),
            retry_policy=RetryPolicy(max_attempts=3, base_delay_seconds=0.01, max_delay_seconds=0.1, jitter_ratio=0.0),
            producer_cls=lambda _cfg: producer,
            consumer_cls=lambda _cfg: consumer,
            sleep_fn=sleeps.append,
            random_fn=lambda: 0.0,
        )

        with self.assertRaisesRegex(TypeError, "key must be bytes-like"):
            adapter.produce({"event_id": "evt-1"}, key=123)

        self.assertEqual(producer.produce_attempts, 1)
        self.assertEqual(producer.calls, [])
        self.assertEqual(sleeps, [])

    def test_permanent_header_error_fails_fast_without_retry(self):
        producer = FakeProducer(
            {},
            error_on_attempt=1,
            error=ValueError("header values must be strings"),
        )
        consumer = FakeConsumer({})
        adapter = KafkaAdapter(
            KafkaConfig(brokers="localhost:9092", topic="events", group_id="g1", dlq_topic="events.dlq"),
            producer_cls=lambda _cfg: producer,
            consumer_cls=lambda _cfg: consumer,
        )

        with self.assertRaisesRegex(ValueError, "header values must be strings"):
            adapter.produce({"event_id": "evt-1"}, headers={"x": 123})

        self.assertEqual(producer.produce_attempts, 1)
        self.assertEqual(producer.calls, [])

    def test_only_transient_kafka_errors_are_retried(self):
        transient = FakeProducer(
            {},
            error_on_attempt=1,
            error=FakeKafkaException(FakeKafkaError(FakeKafkaError._TRANSPORT)),
        )
        sleeps = []
        adapter = KafkaAdapter(
            KafkaConfig(brokers="localhost:9092", topic="events", group_id="g1", dlq_topic="events.dlq"),
            retry_policy=RetryPolicy(max_attempts=3, base_delay_seconds=0.01, max_delay_seconds=0.1, jitter_ratio=0.0),
            producer_cls=lambda _cfg: transient,
            consumer_cls=lambda _cfg: FakeConsumer({}),
            kafka_error_cls=FakeKafkaError,
            sleep_fn=sleeps.append,
            random_fn=lambda: 0.0,
        )
        adapter.produce({"event_id": "evt-1"})
        self.assertEqual(transient.produce_attempts, 2)
        self.assertEqual(len(transient.calls), 1)

        permanent = FakeProducer(
            {},
            error_on_attempt=1,
            error=FakeKafkaException(FakeKafkaError(FakeKafkaError._INVALID_ARG)),
        )
        permanent_adapter = KafkaAdapter(
            KafkaConfig(brokers="localhost:9092", topic="events", group_id="g1", dlq_topic="events.dlq"),
            producer_cls=lambda _cfg: permanent,
            consumer_cls=lambda _cfg: FakeConsumer({}),
            kafka_error_cls=FakeKafkaError,
        )
        with self.assertRaises(FakeKafkaException):
            permanent_adapter.produce({"event_id": "evt-2"})
        self.assertEqual(permanent.produce_attempts, 1)

    def test_delivery_callback_errors_follow_kafka_retryability(self):
        cases = (
            ("transient", FakeKafkaError(FakeKafkaError._TRANSPORT), 2, False),
            ("permanent", FakeKafkaError(99), 1, True),
            ("unknown", RuntimeError("unknown callback error"), 1, True),
            ("retriable-unknown-code", FakeKafkaError(777, retriable=True), 2, False),
            ("permanent-unknown-code", FakeKafkaError(777, retriable=False), 1, True),
            (
                "retriable-raises-transient-code",
                RaisingRetriableKafkaError(FakeKafkaError._TRANSPORT),
                2,
                False,
            ),
            (
                "retriable-raises-unclassified-code",
                RaisingRetriableKafkaError(777),
                1,
                True,
            ),
        )
        for label, callback_error, attempts, should_fail in cases:
            with self.subTest(error=label):
                producer = FakeProducer(
                    {},
                    callback_error_on_attempt=1,
                    callback_error=callback_error,
                )
                sleeps = []
                adapter = KafkaAdapter(
                    KafkaConfig(
                        brokers="localhost:9092",
                        topic="events",
                        group_id="g1",
                        dlq_topic="events.dlq",
                    ),
                    retry_policy=RetryPolicy(
                        max_attempts=3,
                        base_delay_seconds=0.01,
                        max_delay_seconds=0.1,
                        jitter_ratio=0.0,
                    ),
                    producer_cls=lambda _cfg: producer,
                    consumer_cls=lambda _cfg: FakeConsumer({}),
                    kafka_error_cls=FakeKafkaError,
                    sleep_fn=sleeps.append,
                    random_fn=lambda: 0.0,
                )

                if should_fail:
                    with self.assertRaisesRegex(RuntimeError, "Kafka delivery error"):
                        adapter.produce({"event_id": "evt-callback"})
                else:
                    adapter.produce({"event_id": "evt-callback"})

                self.assertEqual(producer.produce_attempts, attempts)
                self.assertEqual(len(sleeps), attempts - 1)

    def test_producer_enables_idempotence_and_allows_override(self):
        configs = []

        def make_producer(cfg):
            configs.append(cfg)
            return FakeProducer(cfg)

        KafkaAdapter(
            KafkaConfig(brokers="localhost:9092", topic="events", group_id="g1", dlq_topic="events.dlq"),
            producer_cls=make_producer,
            consumer_cls=lambda _cfg: FakeConsumer({}),
        )
        self.assertIs(configs[0]["enable.idempotence"], True)

        KafkaAdapter(
            KafkaConfig(
                brokers="localhost:9092",
                topic="events",
                group_id="g1",
                dlq_topic="events.dlq",
                extra_producer_config={"enable.idempotence": False},
            ),
            producer_cls=make_producer,
            consumer_cls=lambda _cfg: FakeConsumer({}),
        )
        self.assertIs(configs[1]["enable.idempotence"], False)

    def test_consume_ack_and_dlq_payload(self):
        valid_message = FakeMessage(json.dumps({"event_id": "evt-ok"}).encode("utf-8"), topic="events", offset=10)
        invalid_message = FakeMessage(b"{bad-json", topic="events", offset=11)

        producer = FakeProducer({})
        consumer = FakeConsumer({}, messages=[invalid_message, valid_message])

        adapter = KafkaAdapter(
            KafkaConfig(brokers="localhost:9092", topic="events", group_id="g1", dlq_topic="events.dlq"),
            producer_cls=lambda _cfg: producer,
            consumer_cls=lambda _cfg: consumer,
        )

        records = list(adapter.consume(batch_size=1, timeout=0))
        self.assertEqual(len(records), 1)
        source, payload = records[0]
        self.assertEqual(payload["event_id"], "evt-ok")
        self.assertEqual(source.offset, 10)

        adapter.ack(source)
        self.assertEqual(len(consumer.commits), 2)
        self.assertEqual(consumer.commits[0]["message"].offset(), 11)  # invalid JSON was DLQ'd and committed
        self.assertEqual(consumer.commits[1]["message"].offset(), 10)

        self.assertEqual(len(producer.calls), 1)
        self.assertEqual(producer.calls[0]["topic"], "events.dlq")
        dlq_payload = json.loads(producer.calls[0]["value"].decode("utf-8"))
        self.assertEqual(dlq_payload["attempts"], 1)
        self.assertIn("invalid-json", dlq_payload["reason"])

    def test_close_flushes_producer_and_consumer(self):
        producer = FakeProducer({})
        consumer = FakeConsumer({})

        adapter = KafkaAdapter(
            KafkaConfig(brokers="localhost:9092", topic="events", group_id="g1", dlq_topic="events.dlq"),
            producer_cls=lambda _cfg: producer,
            consumer_cls=lambda _cfg: consumer,
        )

        adapter.close()

        self.assertEqual(producer.flush_calls, [10.0])
        self.assertTrue(consumer.closed)


if __name__ == "__main__":
    unittest.main()
