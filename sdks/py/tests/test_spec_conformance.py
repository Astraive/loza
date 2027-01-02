from __future__ import annotations

import gzip
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

import loza
from loza.core.http_client import CollectorClient, _validate_ingest_envelope
from loza.sinks.httpbatch import HTTPBatchSink

ALL_MANIFEST_CATEGORIES: tuple[str, ...] = (
    "valid",
    "loose_only_valid",
    "invalid",
    "strict_only_invalid",
    "invalid_ingest",
    "invalid_collector_response",
    "invalid_limits",
    "emitted_shape",
    "collector_ack_behavior",
    "ingest_envelopes",
    "config_precedence",
    "sdk_equivalence",
    "behavioral_batching",
    "behavioral_retries",
    "behavioral_redaction",
    "behavioral_context_propagation",
    "behavioral_idempotency",
    "behavioral_error_handling",
    "behavioral_config_precedence",
    "behavioral_flush_shutdown",
)


def _spec_root() -> Path:
    return Path(__file__).resolve().parents[3] / "spec"


def _load_manifest() -> dict[str, Any]:
    manifest_path = _spec_root() / "conformance" / "manifest.json"
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    payload["_manifest_dir"] = str(manifest_path.parent)
    return payload


def _load_payload(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _fixture_paths(manifest: dict[str, Any], key: str) -> list[Path]:
    root = Path(manifest["_manifest_dir"])
    return [(root / rel).resolve() for rel in manifest.get(key, [])]


def _build_validator(schema_path: Path) -> Draft202012Validator:
    schema_dir = _spec_root() / "schemas" / "json"
    registry = Registry()
    for candidate in sorted(schema_dir.glob("*.json")):
        doc = json.loads(candidate.read_text(encoding="utf-8"))
        if isinstance(doc, dict) and "$id" in doc:
            registry = registry.with_resource(
                str(doc["$id"]),
                Resource.from_contents(doc, default_specification=DRAFT202012),
            )
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    return Draft202012Validator(
        schema,
        registry=registry,
        format_checker=Draft202012Validator.FORMAT_CHECKER,
    )


def _event_validators(manifest: dict[str, Any]) -> tuple[Draft202012Validator, Draft202012Validator]:
    manifest_dir = Path(manifest["_manifest_dir"])
    loose = _build_validator((manifest_dir / manifest["loose_schema"]).resolve())
    strict = _build_validator((manifest_dir / manifest["strict_schema"]).resolve())
    return loose, strict


def _lookup(payload: dict[str, Any], path: str) -> Any:
    current: Any = payload
    for segment in path.split("."):
        assert isinstance(current, dict), f"expected object at {segment!r} in {path!r}"
        assert segment in current, f"missing {segment!r} in {path!r}"
        current = current[segment]
    return current


def _lookup_attr(payload: dict[str, Any], key: str) -> Any:
    try:
        return _lookup(payload, key)
    except AssertionError:
        pass
    attrs = payload.get("attrs")
    if isinstance(attrs, dict):
        if key in attrs:
            return attrs[key]
        try:
            return _lookup(attrs, key)
        except AssertionError:
            pass
    raise AssertionError(f"key {key!r} not found in payload or attrs: {payload}")


def _serve_sequence(
    responses: list[tuple[int, bytes]],
) -> tuple[ThreadingHTTPServer, str, list[dict[str, Any]]]:
    captured: list[dict[str, Any]] = []
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            if self.headers.get("Content-Encoding", "").lower() == "gzip":
                raw = gzip.decompress(raw)
            with lock:
                idx = min(len(captured), len(responses) - 1)
                status, body = responses[idx]
                captured.append(json.loads(raw.decode("utf-8")))
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, fmt: str, *args: object) -> None:  # noqa: A003
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, f"http://127.0.0.1:{server.server_address[1]}", captured


def test_manifest_fixture_groups_exist() -> None:
    manifest = _load_manifest()
    for key in ALL_MANIFEST_CATEGORIES:
        paths = _fixture_paths(manifest, key)
        assert paths, f"expected fixtures in group {key}"
        for path in paths:
            assert path.exists(), f"missing fixture {path}"


def test_valid_golden_fixtures_match_manifest_schemas() -> None:
    manifest = _load_manifest()
    loose, strict = _event_validators(manifest)
    for path in _fixture_paths(manifest, "valid"):
        payload = _load_payload(path)
        assert list(loose.iter_errors(payload)) == [], f"loose schema failed on {path.name}"
        assert list(strict.iter_errors(payload)) == [], f"strict schema failed on {path.name}"


def test_invalid_golden_fixtures_fail_manifest_schemas() -> None:
    manifest = _load_manifest()
    loose, strict = _event_validators(manifest)
    for path in _fixture_paths(manifest, "invalid"):
        payload = _load_payload(path)
        assert list(loose.iter_errors(payload)), f"expected loose schema failure on {path.name}"
        assert list(strict.iter_errors(payload)), f"expected strict schema failure on {path.name}"


def test_alias_mode_fixtures_match_loose_vs_strict_schemas() -> None:
    manifest = _load_manifest()
    loose, strict = _event_validators(manifest)
    for path in _fixture_paths(manifest, "loose_only_valid") + _fixture_paths(manifest, "strict_only_invalid"):
        payload = _load_payload(path)
        assert list(loose.iter_errors(payload)) == [], f"expected loose pass on {path.name}"
        assert list(strict.iter_errors(payload)), f"expected strict failure on {path.name}"


def test_invalid_ingest_collector_response_and_limits_fixtures() -> None:
    manifest = _load_manifest()
    ingest_validator = _build_validator(_spec_root() / "schemas" / "json" / "ingest.schema.json")
    collector_validator = _build_validator(_spec_root() / "schemas" / "json" / "collector-response.schema.json")

    for path in _fixture_paths(manifest, "invalid_ingest"):
        payload = _load_payload(path)
        assert list(ingest_validator.iter_errors(payload))
        with pytest.raises(ValueError):
            _validate_ingest_envelope(payload)

    for path in _fixture_paths(manifest, "invalid_collector_response"):
        payload = _load_payload(path)
        assert list(collector_validator.iter_errors(payload))

    for path in _fixture_paths(manifest, "invalid_limits"):
        payload = _load_payload(path)
        assert path.stat().st_size > 65536 or len(str(payload.get("message", ""))) >= 800


def test_emitted_shape_fixtures() -> None:
    manifest = _load_manifest()
    _, strict = _event_validators(manifest)
    for path in _fixture_paths(manifest, "emitted_shape"):
        fixture = _load_payload(path)
        logger = loza.New(loza.Test(fixture["params"]["service"]))
        ctx = logger.start_event(
            loza.Params(
                event=fixture["params"]["event"],
                kind=fixture["params"]["kind"],
                service=fixture["params"]["service"],
                method=fixture["params"]["method"],
                path=fixture["params"]["path"],
                route=fixture["params"]["route"],
                status_code=fixture["params"]["status_code"],
            )
        )
        for key, value in fixture["attrs"].items():
            logger.set(ctx, **{key: value})
        logger.finish(ctx, fixture["finish"]["outcome"])
        payload = json.loads(logger.emit(ctx))
        assert list(strict.iter_errors(payload)) == []
        for field_path in fixture["expected"]["present"]:
            _lookup(payload, field_path)
        for field_path, want in fixture["expected"]["equals"].items():
            assert _lookup(payload, field_path) == want


def test_collector_ack_behavior_manifest_fixtures() -> None:
    manifest = _load_manifest()
    collector_validator = _build_validator(_spec_root() / "schemas" / "json" / "collector-response.schema.json")
    sample_event = (
        '{"event_id":"evt_1","service":"checkout","event":"payment.completed",'
        '"schema_version":"v1","event_version":"v1","timestamp":"2026-01-01T00:00:00Z","kind":"event"}'
    )
    for path in _fixture_paths(manifest, "collector_ack_behavior"):
        fixture = _load_payload(path)
        if "response" not in fixture:
            assert list(collector_validator.iter_errors(fixture)) == []
            continue
        assert list(collector_validator.iter_errors(fixture["response"])) == []
        server, url, _ = _serve_sequence([(fixture["http_status"], json.dumps(fixture["response"]).encode("utf-8"))])
        try:
            sink = HTTPBatchSink(url, service="checkout", retries=0, base_delay=0.0, batch_size=1)
            if fixture["expected"]["outcome"] == "success":
                sink.write(sample_event)
            else:
                with pytest.raises(RuntimeError, match=fixture["expected"].get("message_contains", "")):
                    sink.write(sample_event)
        finally:
            server.shutdown()
            server.server_close()


def test_ingest_envelope_manifest_fixtures() -> None:
    manifest = _load_manifest()
    ingest_validator = _build_validator(_spec_root() / "schemas" / "json" / "ingest.schema.json")
    loose, _ = _event_validators(manifest)
    for path in _fixture_paths(manifest, "ingest_envelopes"):
        fixture = _load_payload(path)
        mode = fixture.get("mode")
        if mode == "wrapped_batch":
            assert list(ingest_validator.iter_errors(fixture["body"])) == []
            client = CollectorClient("http://collector.example/events", service="checkout")
            encoded = [json.dumps(ev, separators=(",", ":")) for ev in fixture["input_events"]]
            envelope = json.loads(client.envelope(encoded).decode("utf-8"))
            assert list(ingest_validator.iter_errors(envelope)) == []
            expected = fixture["expected"]
            assert envelope["api_version"] == expected["api_version"]
            assert envelope["source"]["service"] == expected["source.service"]
            assert len(envelope["events"]) == expected["events_count"]
            assert envelope["events"][0]["event"] == expected["first_event.event"]
            assert envelope["events"][0]["service"] == expected["first_event.service"]
        elif mode == "single_event":
            assert list(loose.iter_errors(fixture["body"])) == []
        elif mode == "ndjson":
            assert fixture["body_lines"]
            for line in fixture["body_lines"]:
                assert list(loose.iter_errors(json.loads(line))) == []


def test_sdk_equivalence_manifest_fixtures() -> None:
    manifest = _load_manifest()
    _, strict = _event_validators(manifest)
    for path in _fixture_paths(manifest, "sdk_equivalence"):
        fixture = _load_payload(path)
        sink = loza.MemorySink()
        logger = loza.New(loza.Test(fixture["service"]).with_sink(sink))
        ctx = logger.start_event(
            loza.Params(
                service=fixture["service"],
                event=fixture["event"],
                kind=fixture["kind"],
                level=fixture["level"],
            )
        )
        for key, value in fixture.get("attrs", {}).items():
            logger.set(ctx, **{key: value})
        logger.finish(ctx, fixture["outcome"])
        logger.emit(ctx)
        logger.flush()

        emitted = json.loads(sink.events[0])
        assert list(strict.iter_errors(emitted)) == []
        for field in ("schema_version", "event_version", "service", "event", "kind", "level", "outcome"):
            assert emitted[field] == fixture[field]


def test_behavioral_batching_fixtures() -> None:
    manifest = _load_manifest()
    for path in _fixture_paths(manifest, "behavioral_batching"):
        fixture = _load_payload(path)
        server, url, captured = _serve_sequence(
            [(202, json.dumps({"status": "accepted", "accepted": len(fixture["events"])}).encode("utf-8"))]
        )
        try:
            logger = loza.New(loza.Test(fixture["config"]["service"]).with_sink(loza.NoopSink()))
            encoded_batch: list[str] = []
            for item in fixture["events"]:
                ctx = logger.start_event(
                    loza.Params(
                        service=item["params"]["service"],
                        event=item["params"]["event"],
                        kind=item["params"]["kind"],
                    )
                )
                for key, value in item.get("attrs", {}).items():
                    logger.set(ctx, **{key: value})
                logger.finish(ctx, item["finish"]["outcome"])
                encoded_batch.append(logger.emit(ctx))
            sink = HTTPBatchSink(url, service=fixture["config"]["service"], retries=0)
            sink.write_batch(encoded_batch)
        finally:
            server.shutdown()
            server.server_close()

        assert len(captured) == 1
        envelope = captured[0]
        expected = fixture["expected"]
        assert envelope["api_version"] == expected["api_version"]
        assert envelope["source"]["service"] == expected["source_service"]
        assert len(envelope["events"]) == expected["events_count"]
        assert [ev["event"] for ev in envelope["events"]] == expected["event_names"]


def test_behavioral_retries_fixtures() -> None:
    manifest = _load_manifest()
    for path in _fixture_paths(manifest, "behavioral_retries"):
        fixture = _load_payload(path)
        responses = [
            (r["http_status"], json.dumps(r["body"]).encode("utf-8")) for r in fixture["transport"]["responses"]
        ]
        server, url, captured = _serve_sequence(responses)
        try:
            sink = HTTPBatchSink(
                url,
                service=fixture["config"]["service"],
                retries=fixture["config"]["max_retries"],
                base_delay=0.001,
                max_delay=0.01,
                batch_size=1,
            )
            logger = loza.New(loza.Test(fixture["config"]["service"]).with_sink(sink))
            ctx = logger.start_event(
                loza.Params(
                    service=fixture["params"]["service"],
                    event=fixture["params"]["event"],
                    kind=fixture["params"]["kind"],
                )
            )
            for key, value in fixture.get("attrs", {}).items():
                logger.set(ctx, **{key: value})
            logger.finish(ctx, fixture["finish"]["outcome"])
            logger.emit(ctx)
        finally:
            server.shutdown()
            server.server_close()

        assert len(captured) == fixture["expected"]["attempts"]


def test_behavioral_redaction_fixtures() -> None:
    manifest = _load_manifest()
    for path in _fixture_paths(manifest, "behavioral_redaction"):
        fixture = _load_payload(path)
        sink = loza.MemorySink()
        logger = loza.New(loza.Test(fixture["config"]["service"]).with_sink(sink))
        ctx = logger.start_event(
            loza.Params(
                service=fixture["params"]["service"],
                event=fixture["params"]["event"],
                kind=fixture["params"]["kind"],
            )
        )
        for key, value in fixture["attrs"].items():
            logger.set(ctx, **{key: value})
        logger.finish(ctx, fixture["finish"]["outcome"])
        raw = logger.emit(ctx)
        payload = json.loads(raw)

        for secret in fixture["expected"]["not_contains"]:
            assert secret not in raw
        for key in fixture["expected"]["redacted_keys"]:
            assert _lookup_attr(payload, key) == fixture["expected"]["redacted_value"]
        for key, want in fixture["expected"]["preserved"].items():
            assert _lookup_attr(payload, key) == want


def test_behavioral_context_propagation_fixtures() -> None:
    manifest = _load_manifest()
    for path in _fixture_paths(manifest, "behavioral_context_propagation"):
        fixture = _load_payload(path)
        p = fixture["params"]
        logger = loza.New(loza.Test(p["service"]))
        ctx = logger.start_event(
            loza.Params(
                service=p["service"],
                event=p["event"],
                kind=p["kind"],
                method=p.get("method", ""),
                path=p.get("path", ""),
                trace_id=p.get("trace_id", ""),
                span_id=p.get("span_id", ""),
                request_id=p.get("request_id", ""),
            )
        )
        for key, value in fixture.get("attrs", {}).items():
            logger.set(ctx, **{key: value})
        logger.finish(ctx, fixture["finish"]["outcome"])
        payload = json.loads(logger.emit(ctx))
        for field_path in fixture["expected"]["present"]:
            _lookup(payload, field_path)
        for field_path, want in fixture["expected"]["equals"].items():
            assert _lookup_attr(payload, field_path) == want


def test_behavioral_idempotency_fixtures() -> None:
    manifest = _load_manifest()
    for path in _fixture_paths(manifest, "behavioral_idempotency"):
        fixture = _load_payload(path)
        sink = loza.MemorySink()
        logger = loza.New(loza.Test(fixture["params"]["service"]).with_sink(sink))
        ctx = logger.start_event(
            loza.Params(
                service=fixture["params"]["service"],
                event=fixture["params"]["event"],
                kind=fixture["params"]["kind"],
            )
        )
        for key, value in fixture.get("attrs", {}).items():
            logger.set(ctx, **{key: value})
        logger.finish(ctx, fixture["finish"]["outcome"])
        try:
            logger.finish(ctx, fixture["duplicate_finish"]["outcome"])
        except Exception:
            pass
        logger.emit(ctx)
        if fixture.get("duplicate_emit"):
            try:
                logger.emit(ctx)
            except Exception:
                pass
        assert len(sink.events) == fixture["expected"]["emitted_count"]
        payload = json.loads(sink.events[0])
        for key, want in fixture["expected"]["equals"].items():
            assert _lookup_attr(payload, key) == want


def test_behavioral_error_handling_fixtures() -> None:
    manifest = _load_manifest()
    _, strict = _event_validators(manifest)
    for path in _fixture_paths(manifest, "behavioral_error_handling"):
        fixture = _load_payload(path)
        logger = loza.New(loza.Test(fixture["params"]["service"]))
        ctx = logger.start_event(
            loza.Params(
                service=fixture["params"]["service"],
                event=fixture["params"]["event"],
                kind=fixture["params"]["kind"],
            )
        )
        for key, value in fixture.get("attrs", {}).items():
            logger.set(ctx, **{key: value})
        finish_cfg = fixture["finish"]
        err_exc = RuntimeError(finish_cfg["error_message"])
        if finish_cfg.get("error_code"):
            err_exc.code = finish_cfg["error_code"]  # type: ignore[attr-defined]
        if "error_retriable" in finish_cfg:
            err_exc.retriable = bool(finish_cfg["error_retriable"])  # type: ignore[attr-defined]
        if finish_cfg.get("error_cause"):
            err_exc.__cause__ = RuntimeError(finish_cfg["error_cause"])
        if finish_cfg.get("error_stack_repeat"):
            unit = str(finish_cfg.get("error_stack_unit") or "frame\n")
            err_exc.stack = unit * int(finish_cfg["error_stack_repeat"])  # type: ignore[attr-defined]
        logger.finish_error(ctx, err_exc)
        raw = logger.emit(ctx)
        payload = json.loads(raw)
        assert list(strict.iter_errors(payload)) == []
        for field_path in fixture["expected"]["present"]:
            _lookup(payload, field_path)
        for field_path, want in fixture["expected"]["equals"].items():
            assert _lookup_attr(payload, field_path) == want
        for field_path in fixture["expected"].get("absent", []):
            with pytest.raises((KeyError, AssertionError)):
                _lookup(payload, field_path)
        max_stack_limit = fixture["expected"].get("max_stack_bytes", fixture["expected"].get("max_stack_length"))
        if max_stack_limit is not None:
            stack = payload["error"]["stack"]
            assert isinstance(stack, str) and 0 < len(stack.encode("utf-8")) <= int(max_stack_limit)
        assert fixture["expected"]["error_message_contains"] in raw


def test_behavioral_config_precedence_fixtures(monkeypatch: pytest.MonkeyPatch) -> None:
    manifest = _load_manifest()
    for path in _fixture_paths(manifest, "behavioral_config_precedence"):
        fixture = _load_payload(path)
        for key, value in fixture["env"].items():
            monkeypatch.setenv(key, value)
        sink = loza.MemorySink()
        cfg = (
            loza.Config(
                service=fixture["config"]["service"],
                environment=fixture["config"]["environment"],
            )
            .with_sink(sink)
            .with_async(False)
        )
        logger = loza.Logger(cfg)
        ctx = logger.start_event(
            loza.Params(
                event=fixture["params"]["event"],
                kind=fixture["params"]["kind"],
            )
        )
        for key, value in fixture.get("attrs", {}).items():
            logger.set(ctx, **{key: value})
        logger.finish(ctx, fixture["finish"]["outcome"])
        logger.emit(ctx)
        payload = json.loads(sink.events[0])
        for key, want in fixture["expected"]["equals"].items():
            assert _lookup_attr(payload, key) == want


def test_behavioral_flush_shutdown_fixtures() -> None:
    manifest = _load_manifest()
    for path in _fixture_paths(manifest, "behavioral_flush_shutdown"):
        fixture = _load_payload(path)
        sink = loza.MemorySink()
        logger = loza.New(loza.Test(fixture["config"]["service"]).with_sink(sink))
        for item in fixture["events"]:
            ctx = logger.start_event(
                loza.Params(
                    service=item["params"]["service"],
                    event=item["params"]["event"],
                    kind=item["params"]["kind"],
                )
            )
            for key, value in item.get("attrs", {}).items():
                logger.set(ctx, **{key: value})
            logger.finish(ctx, item["finish"]["outcome"])
            logger.emit(ctx)
        for action in fixture["actions"]:
            if action == "flush":
                logger.flush()
            elif action == "shutdown":
                logger.shutdown()
        events = [json.loads(raw) for raw in sink.events]
        assert len(events) == fixture["expected"]["emitted_count"]
        assert [ev["event"] for ev in events] == fixture["expected"]["event_names"]
