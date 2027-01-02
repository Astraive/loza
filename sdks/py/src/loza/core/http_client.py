from __future__ import annotations

import base64
import gzip
import http.client
import json
import socket
import time
import urllib.request
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from ipaddress import ip_address
from os import getenv
from typing import Any, Iterable
from urllib.parse import quote, urlencode, urlparse
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen
from ..generated.spec_contract import (
    COLLECTOR_ROUTES,
    CollectorResponse,
    DEFAULT_MAX_RETRIES,
    LOZA_INGEST_API_VERSION,
    MAX_COLLECTOR_RESPONSE_BYTES,
    build_ingest_envelope,
    clamp_retry_delay_ms,
    classify_collector_response,
    parse_collector_response,
    validate_event_payload,
)
from ..version import SDK_VERSION
from .dsn import is_public_dsn_username


class InstrumentedHTTPClient:
    def open(self, request: Request, timeout: float = 5.0):
        return urlopen(request, timeout=timeout)


def _decode_event(encoded: str) -> dict:
    payload = json.loads(encoded)
    if not isinstance(payload, dict):
        raise ValueError("encoded events must decode to JSON objects")
    validate_event_payload(payload, strict=False)
    return payload


def _build_ingest_body(encoded_events: Iterable[str], sdk_name: str, sdk_version: str, service: str) -> bytes:
    events = [_decode_event(encoded) for encoded in encoded_events]
    if not events:
        raise ValueError("collector batch must contain at least one event")
    envelope = build_ingest_envelope(events, sdk_name, sdk_version, service)
    _validate_ingest_envelope(envelope)
    return json.dumps(envelope, separators=(",", ":")).encode("utf-8")


def _parse_collector_response_body(raw: bytes) -> tuple[dict, CollectorResponse]:
    payload: dict = {}
    if raw:
        payload_obj = json.loads(raw.decode("utf-8"))
        if not isinstance(payload_obj, dict):
            raise ValueError("collector response must be a JSON object")
        payload = payload_obj
    return payload, parse_collector_response(payload)


def _collector_response_summary(response: CollectorResponse) -> str:
    return (
        response.error
        or response.reason
        or f"accepted={response.accepted} rejected={response.rejected} invalid={response.invalid}"
    )


def _collector_response_outcome(status: int, response: CollectorResponse) -> tuple[str, str]:
    if classify_collector_response is not None:
        return classify_collector_response(status, response)
    retryable, reason = response.retryable_error()
    if retryable:
        return "retryable", reason or _collector_response_summary(response)
    if status in {429, 503}:
        return "retryable", reason or _collector_response_summary(response)
    if (
        200 <= status < 300
        and response.status == "quarantined"
        and response.rejected <= 0
        and response.invalid <= 0
        and not any(ack.status in {"rejected", "invalid"} for ack in response.acks)
    ):
        return "success", ""
    failed, reason = response.permanent_failure()
    if failed or status >= 300:
        return "permanent", reason or _collector_response_summary(response)
    return "success", ""


def _validate_ingest_envelope(payload: dict) -> None:
    errors: list[str] = []
    if payload.get("api_version") != LOZA_INGEST_API_VERSION:
        errors.append('field "api_version" must match the ingest contract')
    source = payload.get("source")
    if not isinstance(source, dict):
        errors.append('field "source" must be a JSON object')
    else:
        for key in ("sdk", "version", "service"):
            value = source.get(key)
            if not isinstance(value, str) or not value.strip():
                errors.append(f'field "source.{key}" must be a non-empty string')
    events = payload.get("events")
    if not isinstance(events, list) or not events:
        errors.append('field "events" must be a non-empty array')
    elif any(not isinstance(item, dict) for item in events):
        errors.append('field "events" must contain JSON objects only')
    if errors:
        raise ValueError("; ".join(errors))


def _parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    value = value.strip()
    if not value:
        return None
    try:
        seconds = float(value)
        return max(0.0, seconds)
    except ValueError:
        pass
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError, IndexError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    delay = (parsed - datetime.now(timezone.utc)).total_seconds()
    return delay if delay > 0 else 0.0


def _extract_retry_after_seconds(headers_obj: Any, parsed: CollectorResponse) -> float | None:
    retry_after_ms = getattr(parsed, "retry_after_ms", None)
    if isinstance(retry_after_ms, (int, float)):
        return float(retry_after_ms) / 1000.0
    return _parse_retry_after(headers_obj.get("Retry-After") if headers_obj else None)


def _retry_delay(attempt: int, base_delay: float, max_delay: float, retry_after: float | None = None) -> float:
    if retry_after is not None:
        return clamp_retry_delay_ms(retry_after * 1000.0, max_delay * 1000.0) / 1000.0
    return min(max_delay, base_delay * (2**attempt))


def _read_bounded(resp: Any, limit: int = MAX_COLLECTOR_RESPONSE_BYTES) -> bytes:
    """Read at most ``limit`` bytes from an HTTP response body."""
    try:
        raw = resp.read(limit + 1)
    except TypeError:
        raw = resp.read()
    if isinstance(raw, str):
        raw = raw.encode("utf-8")
    if len(raw) > limit:
        raise ValueError(f"collector response exceeds {limit} bytes")
    return raw


class CollectorClient:
    def __init__(
        self,
        endpoint: str,
        api_key: str = "",
        auth_header: str = "Authorization",
        timeout: float = 2.0,
        retries: int = DEFAULT_MAX_RETRIES,
        sdk_name: str = "loza-py",
        sdk_version: str = SDK_VERSION,
        service: str = "",
        username: str = "",
        password: str = "",
        http_client: Any = None,
        collector_name: str = "",
        enable_compression: bool = False,
    ) -> None:
        _validate_collector_endpoint(endpoint)
        _validate_basic_auth_endpoint(endpoint, username, password)
        _validate_auth_requires_https(endpoint, api_key=api_key, username=username, password=password)
        _validate_credentialed_endpoint(endpoint, api_key, username, password)
        self.endpoint = endpoint
        self.api_key = api_key
        self.auth_header = auth_header
        self.timeout = timeout
        self.retries = retries
        self.sdk_name = sdk_name
        self.sdk_version = sdk_version
        self.service = service
        self.username = username
        self.password = password
        self.collector_name = collector_name
        self.enable_compression = enable_compression
        # An injected opener (with an ``open(request, timeout)`` method) handles
        # every request, enabling instrumentation and mocking. When none is
        # supplied we keep the legacy transport, including the redirect guard
        # on the credentialed batch path.
        self.http_client = http_client

    def _route_path(self, route_key: str, resolved_path: str | None = None) -> str:
        route = COLLECTOR_ROUTES[route_key]
        path = resolved_path if resolved_path is not None else route["path"]
        if route["scope"] == "dataRoute" and self.collector_name:
            return f"/collectors/{_quote_segment(self.collector_name)}{path}"
        return path

    def _open(self, request: Request, timeout: float, *, guarded: bool = False):
        """Open a request through the injected client, or the default transport.

        The default transport always goes through the module-level ``_open`` so
        the resolved IP is validated at connection time and the socket is pinned
        to it. Without this, a hostname that resolves to a public address at
        construction time could be re-resolved to a private address when the
        connection is actually made (DNS rebinding).
        """
        if self.http_client is not None:
            return self.http_client.open(request, timeout=timeout)
        return _open(request, timeout=timeout, endpoint=self.endpoint if guarded else None)

    def _auth_headers(self) -> dict[str, str]:
        if self.api_key:
            if self.auth_header.lower() == "authorization":
                return {self.auth_header: f"Bearer {self.api_key}"}
            return {self.auth_header: self.api_key}
        if self.username or self.password:
            token = base64.b64encode(f"{self.username}:{self.password}".encode("utf-8")).decode("ascii")
            return {self.auth_header: f"Basic {token}"}
        return {}

    def envelope(self, encoded_events: Iterable[str]) -> bytes:
        return _build_ingest_body(encoded_events, self.sdk_name, self.sdk_version, self.service)

    def send_batch(self, encoded_events: Iterable[str]) -> CollectorResponse:
        body = self.envelope(encoded_events)
        headers = {"content-type": "application/json"}
        if self.enable_compression:
            body = gzip.compress(body)
            headers["content-encoding"] = "gzip"
        headers.update(self._auth_headers())
        target_url = self.endpoint
        endpoint_path = urlparse(self.endpoint).path.rstrip("/")
        if endpoint_path == "" or (self.collector_name and "/collectors/" not in endpoint_path):
            target_url = f"{self._base_url()}{self._route_path('ingest')}"
        request = Request(target_url, data=body, headers=headers, method=COLLECTOR_ROUTES["ingest"]["method"])
        last_error: Exception | None = None
        for attempt in range(self.retries + 1):
            try:
                try:
                    with self._open(request, self.timeout, guarded=True) as response:
                        status = getattr(response, "status", response.getcode())
                        headers_obj = getattr(response, "headers", None)
                        raw = _read_bounded(response)
                except HTTPError as exc:
                    status = exc.code
                    headers_obj = exc.headers
                    raw = _read_bounded(exc)
                payload, parsed = _parse_collector_response_body(raw)
                outcome, reason = _collector_response_outcome(status, parsed)
                if outcome == "success":
                    return parsed
                retry_after = _extract_retry_after_seconds(headers_obj, parsed)
                last_error = RuntimeError(
                    f"collector reported {'retryable batch errors' if outcome == 'retryable' else 'batch failure'}: {reason}"
                )
                if outcome == "retryable" and attempt < self.retries:
                    time.sleep(_retry_delay(attempt, 0.05, 1.0, retry_after))
                    continue
                raise last_error
            except (URLError, TimeoutError, OSError, json.JSONDecodeError, ValueError) as exc:
                last_error = exc
                if attempt >= self.retries:
                    break
                time.sleep(min(1.0, 0.05 * (2**attempt)))
        raise RuntimeError(f"collector send failed: {last_error}") from last_error

    def _base_url(self) -> str:
        """Extract host:port base URL from the endpoint."""
        parsed = urlparse(self.endpoint)
        return f"{parsed.scheme}://{parsed.netloc}"

    def health(self) -> bool:
        """Check if the collector is healthy."""
        for route_key in ("health", "healthz"):
            path = self._route_path(route_key)
            req = Request(
                f"{self._base_url()}{path}",
                headers=self._auth_headers(),
                method=COLLECTOR_ROUTES[route_key]["method"],
            )
            try:
                with self._open(req, self.timeout) as resp:
                    data = json.loads(_read_bounded(resp))
                    if isinstance(data, dict) and data.get("status") == "ok":
                        return True
            except (URLError, HTTPError, OSError, ValueError, json.JSONDecodeError):
                continue
        return False

    def ready(self) -> bool:
        """Check if the collector is ready to accept requests."""
        for route_key in ("ready", "readyz"):
            path = self._route_path(route_key)
            req = Request(
                f"{self._base_url()}{path}",
                headers=self._auth_headers(),
                method=COLLECTOR_ROUTES[route_key]["method"],
            )
            try:
                with self._open(req, self.timeout) as resp:
                    data = json.loads(_read_bounded(resp))
                    if isinstance(data, dict) and data.get("status") in ("ok", "ready"):
                        return True
            except (URLError, HTTPError, OSError, ValueError, json.JSONDecodeError):
                continue
        return False

    def version(self) -> dict:
        """Fetch version info from the collector."""
        req = Request(
            f"{self._base_url()}{self._route_path('version')}",
            headers=self._auth_headers(),
            method=COLLECTOR_ROUTES["version"]["method"],
        )
        with self._open(req, self.timeout) as resp:
            return json.loads(_read_bounded(resp))

    def status(self) -> dict:
        """Fetch operational status from the collector."""
        req = Request(
            f"{self._base_url()}{self._route_path('status')}",
            headers=self._auth_headers(),
            method=COLLECTOR_ROUTES["status"]["method"],
        )
        with self._open(req, self.timeout) as resp:
            return json.loads(_read_bounded(resp))

    def tail_lines(
        self,
        timeout: float = 30.0,
        service: str = "",
        kind: str = "",
    ):
        """Stream events from the collector's /tail endpoint.

        Yields parsed event dicts as they arrive. Supports optional
        filtering by service and kind via query parameters.

        Args:
            timeout: Socket read timeout in seconds.
            service: Filter events by service name.
            kind: Filter events by kind (event, log, http, etc.).
        """
        url = f"{self._base_url()}{self._route_path('tail')}"
        params = []
        if service:
            params.append(("service", service))
        if kind:
            params.append(("kind", kind))
        if params:
            url += "?" + urlencode(params)

        request = Request(url, headers={"accept": "application/x-ndjson", **self._auth_headers()})
        with self._open(request, timeout) as response:
            for raw in response:
                line = raw.decode("utf-8").strip()
                if line:
                    try:
                        yield json.loads(line)
                    except json.JSONDecodeError:
                        yield line

    def validate(self, payload: Any) -> dict:
        return _collector_validate(self, payload)

    def ingest(self, encoded_events: Any) -> Any:
        return _collector_ingest(self, encoded_events)

    def query(self, **params: Any) -> dict:
        return _collector_query(self, **params)

    def query_lql(
        self,
        query: str,
        parameters: dict[str, Any] | None = None,
        limit: int = 1000,
    ) -> dict:
        return _collector_query_lql(self, query, parameters=parameters, limit=limit)

    def tail(self, **params: Any) -> dict:
        return _collector_tail(self, **params)

    def delete(self, **params: Any) -> dict:
        return _collector_delete(self, **params)

    def replay(self, **params: Any) -> dict:
        return _collector_replay(self, **params)

    def dlq_list(self, **params: Any) -> dict:
        return _collector_dlq_list(self, **params)

    def dlq_read(self, dlq_id: Any) -> dict:
        return _collector_dlq_read(self, dlq_id)

    def dlq_replay(self, dlq_id: Any) -> dict:
        return _collector_dlq_replay(self, dlq_id)

    def dlq_replay_all(self) -> dict:
        return _collector_dlq_replay_all(self)

    def keys_create(self, **params: Any) -> dict:
        return _collector_keys_create(self, **params)

    def keys_revoke(self, key_id: Any) -> dict:
        return _collector_keys_revoke(self, key_id)

    def keys_rotate(self, key_id: Any) -> dict:
        return _collector_keys_rotate(self, key_id)

    def sinks_list(self) -> dict:
        return _collector_sinks_list(self)

    def sinks_test(self, name: Any) -> dict:
        return _collector_sinks_test(self, name)

    def policy_validate(self, policy: Any) -> dict:
        return _collector_policy_validate(self, policy)

    def schema_check(self, event: Any) -> dict:
        return _collector_schema_check(self, event)

    def schema_publish(self, schema: Any) -> dict:
        return _collector_schema_publish(self, schema)

    def retention_apply(self, policy: Any = None) -> dict:
        return _collector_retention_apply(self, policy=policy)


def _validate_collector_endpoint(endpoint: str) -> None:
    try:
        parsed = urlparse(endpoint)
        parsed.port
    except ValueError as exc:
        raise ValueError("collector endpoint is malformed") from exc
    if parsed.scheme not in {"http", "https"}:
        raise ValueError("collector endpoint must use http or https")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("collector endpoint must not contain credentials")
    if not parsed.hostname:
        raise ValueError("collector endpoint must include a host")
    if _private_endpoint_allowed():
        return
    host = parsed.hostname
    if host in {"localhost", "127.0.0.1", "::1"}:
        return
    try:
        addresses = _resolve_collector_addresses(host, parsed.port or _default_port(parsed.scheme))
    except socket.gaierror:
        return
    for raw in addresses:
        if _is_non_public_address(raw):
            raise ValueError("collector endpoint resolves to a non-public address")


_LOCAL_AUTH_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})


def _validate_basic_auth_endpoint(endpoint: str, username: str, password: str) -> None:
    if not username and password:
        raise ValueError("collector basic auth password requires a username")
    if username and not password and not is_public_dsn_username(username):
        raise ValueError("collector basic auth requires a password unless username is an lz_pub_ capability")
    if not username:
        return
    parsed = urlparse(endpoint)
    if parsed.scheme == "http" and (parsed.hostname or "").lower() not in _LOCAL_AUTH_HOSTS:
        raise ValueError("collector basic auth requires HTTPS except for local endpoints")


def _validate_credentialed_endpoint(endpoint: str, api_key: str, username: str, password: str) -> None:
    """Single URL-validation gate for Bearer and Basic collector credentials."""
    if not username and password:
        raise ValueError("collector basic auth password requires a username")
    if username and not password and not is_public_dsn_username(username):
        raise ValueError("collector basic auth requires a password unless username is an lz_pub_ capability")
    if not api_key and not username:
        return
    parsed = urlparse(endpoint)
    if parsed.scheme == "http" and (parsed.hostname or "").lower() not in _LOCAL_AUTH_HOSTS:
        raise ValueError("collector credentials require HTTPS except for local endpoints")


def _validate_auth_requires_https(endpoint: str, *, api_key: str = "", username: str = "", password: str = "") -> None:
    """Reject cleartext HTTP for non-local endpoints carrying a credential.

    Basic auth, Bearer tokens, and custom API-key headers must never be sent
    over an unencrypted connection. Loopback hosts stay allowed for local dev.
    """
    if not (api_key or username or password):
        return
    parsed = urlparse(endpoint)
    if parsed.scheme == "http" and (parsed.hostname or "").lower() not in _LOCAL_AUTH_HOSTS:
        raise ValueError("authenticated collector endpoints require HTTPS except for local endpoints")


def _private_endpoint_allowed() -> bool:
    return getenv("LOZA_ALLOW_PRIVATE_COLLECTOR_ENDPOINTS", "").lower() in {"1", "true", "yes"}


def _default_port(scheme: str) -> int:
    return 443 if scheme == "https" else 80


def _origin(url: str) -> tuple[str, str, int]:
    """Return the normalized (scheme, host, port) origin of a URL."""
    try:
        parsed = urlparse(url)
        return (parsed.scheme.lower(), (parsed.hostname or "").lower(), parsed.port or _default_port(parsed.scheme))
    except ValueError as exc:
        raise ValueError("redirect target is malformed") from exc


class _SameOriginRedirectHandler(HTTPRedirectHandler):
    """Refuse redirects that would leave the configured collector origin.

    urllib copies the request's custom headers (including Authorization) onto
    the redirected request, and endpoint validation only happens once at
    construction time. Allowing an arbitrary collector-supplied Location would
    therefore forward credentials to an unvalidated host and enable SSRF.
    """

    def __init__(self, endpoint: str) -> None:
        self._endpoint = endpoint

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        try:
            _validate_collector_endpoint(newurl)
            target_origin = _origin(newurl)
            allowed_origin = _origin(self._endpoint)
        except ValueError:
            # A None result makes urllib surface the 3xx as the final response;
            # callers already treat status >= 300 as a failed send.
            return None
        if target_origin != allowed_origin:
            return None
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _open_with_redirect_guard(request: Request, timeout: float, endpoint: str):
    """Open a credentialed request without following off-origin redirects."""
    opener = build_opener(_SameOriginRedirectHandler(endpoint))
    return opener.open(request, timeout=timeout)


def _is_non_public_address(raw: str) -> bool:
    try:
        addr = ip_address(raw)
    except ValueError:
        return False
    return addr.is_private or addr.is_loopback or addr.is_link_local or addr.is_multicast or addr.is_reserved


def _resolve_collector_addresses(host: str, port: int) -> list[str]:
    return list({str(info[4][0]) for info in socket.getaddrinfo(host, port)})


class _PinnedHTTPConnection(http.client.HTTPConnection):
    """HTTP connection whose socket is pinned to a pre-validated IP address."""

    def __init__(self, *args, pinned_ip: str, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._pinned_ip = pinned_ip

    def connect(self) -> None:
        source_address = getattr(self, "source_address", None)
        self.sock = socket.create_connection((self._pinned_ip, self.port), self.timeout, source_address)
        if getattr(self, "_tunnel_host", None):
            getattr(self, "_tunnel")()


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """HTTPS connection pinned to a validated IP but verified against the original host."""

    def __init__(self, *args, pinned_ip: str, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._pinned_ip = pinned_ip

    def connect(self) -> None:
        source_address = getattr(self, "source_address", None)
        self.sock = socket.create_connection((self._pinned_ip, self.port), self.timeout, source_address)
        if getattr(self, "_tunnel_host", None):
            getattr(self, "_tunnel")()
        server_hostname: str | None = self.host
        try:
            ip_address((server_hostname or "").strip("[]"))
        except ValueError:
            pass
        else:
            server_hostname = None
        context = getattr(self, "_context")
        self.sock = context.wrap_socket(self.sock, server_hostname=server_hostname)


class _PinnedHTTPHandler(urllib.request.HTTPHandler):
    def __init__(self, pinned_ip: str) -> None:
        super().__init__()
        self._pinned_ip = pinned_ip

    def http_open(self, req):
        return self.do_open(
            lambda host, port=None, **kwargs: _PinnedHTTPConnection(host, port, pinned_ip=self._pinned_ip, **kwargs),
            req,
        )


class _PinnedHTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, pinned_ip: str) -> None:
        super().__init__()
        self._pinned_ip = pinned_ip

    def https_open(self, req):
        return self.do_open(
            lambda host, port=None, **kwargs: _PinnedHTTPSConnection(host, port, pinned_ip=self._pinned_ip, **kwargs),
            req,
            context=self._context,
        )


def _pinned_urlopen(request: Request, pinned_ip: str, timeout: float, endpoint: str | None = None):
    handler = (
        _PinnedHTTPSHandler(pinned_ip)
        if urlparse(request.full_url).scheme == "https"
        else _PinnedHTTPHandler(pinned_ip)
    )
    handlers: list[urllib.request.BaseHandler] = [handler]
    if endpoint:
        handlers.append(_SameOriginRedirectHandler(endpoint))
    opener = urllib.request.build_opener(*handlers)
    return opener.open(request, timeout=timeout)


def _open(request: Request, timeout: float = 5.0, endpoint: str | None = None):
    """Open a collector request with connection-time SSRF validation.

    The host is resolved and checked immediately before connecting, and the
    socket is pinned to the validated IP so a second DNS answer cannot redirect
    the connection to a private address (DNS rebinding). Hostnames that cannot
    be resolved here fall back to urlopen, preserving offline/mocked callers and
    surfacing any real resolution error through urlopen itself.
    """
    parsed = urlparse(request.full_url)
    host = parsed.hostname
    if not host:
        raise ValueError("collector endpoint must include a host")
    port = parsed.port or _default_port(parsed.scheme)
    if host in {"127.0.0.1", "::1"}:
        # A literal loopback IP has no DNS-rebinding surface and is explicitly
        # allowed, so keep the legacy transport (also preserves mocked callers).
        if endpoint:
            return _open_with_redirect_guard(request, timeout, endpoint)
        return urlopen(request, timeout=timeout)
    allow_private = _private_endpoint_allowed() or host == "localhost"
    try:
        addresses = _resolve_collector_addresses(host, port)
    except socket.gaierror:
        if endpoint:
            return _open_with_redirect_guard(request, timeout, endpoint)
        return urlopen(request, timeout=timeout)
    if not allow_private:
        for raw in addresses:
            if _is_non_public_address(raw):
                raise ValueError("collector endpoint resolves to a non-public address")
    return _pinned_urlopen(request, addresses[0], timeout, endpoint)


def WrapHTTPClient(client=None):
    return client or InstrumentedHTTPClient()


def NewRoundTripper(base=None):
    return base or InstrumentedHTTPClient()


# ── CollectorClient API extensions ──────────────────────────────────────────


def _quote_segment(value: Any) -> str:
    """Percent-encode a single dynamic URL path segment.

    Caller-supplied identifiers must not be able to rewrite the request path
    or inject query parameters/fragments. Encoding each segment with an empty
    ``safe`` set neutralizes ``/``, ``?`` and ``#`` (and other reserved bytes).
    """
    return quote(str(value), safe="")


def _collector_path(*segments: Any) -> str:
    """Build a collector control-plane path from literal and ID segments.

    Every segment is percent-encoded with ``safe=""`` so caller-supplied IDs
    containing ``/``, ``?``, ``#`` or similar characters cannot alter the
    request target. ``quote`` treats ``.`` as unreserved, so a lone ``.`` or
    ``..`` segment is encoded explicitly to prevent path traversal.
    """
    encoded: list[str] = []
    for segment in segments:
        value = quote(str(segment), safe="")
        if value in {".", ".."}:
            value = value.replace(".", "%2E")
        encoded.append(value)
    return "/" + "/".join(encoded)


def _collector_request(
    client: CollectorClient,
    method: str,
    path: str,
    body: Any = None,
    params: dict[str, str] | None = None,
) -> dict:
    url = client._base_url().rstrip("/") + "/" + path.lstrip("/")
    if params:
        url += "?" + urlencode(params)
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"content-type": "application/json"} if body is not None else {}
    headers.update(client._auth_headers())
    req = Request(url, data=data, headers=headers, method=method)
    with client._open(req, client.timeout) as resp:
        raw = _read_bounded(resp)
        return json.loads(raw.decode("utf-8")) if raw else {}


def _collector_validate(self: CollectorClient, payload: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["validate"]["method"],
        self._route_path("validate"),
        payload,
    )


def _collector_ingest(self: CollectorClient, encoded_events: Any) -> Any:
    return self.send_batch(encoded_events)


def _collector_query(self: CollectorClient, **params: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["query"]["method"],
        self._route_path("query"),
        body=params,
    )


def _collector_query_lql(
    self: CollectorClient,
    query: str,
    parameters: dict[str, Any] | None = None,
    limit: int = 1000,
) -> dict:
    if not isinstance(query, str) or not query.strip():
        raise ValueError("LQL query source is required")
    normalized_limit = max(1, min(int(limit), 1000))
    return _collector_request(
        self,
        COLLECTOR_ROUTES["query_lql"]["method"],
        self._route_path("query_lql"),
        body={
            "query": query,
            "parameters": parameters or {},
            "limit": normalized_limit,
        },
    )


def _collector_tail(self: CollectorClient, **params: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["tail"]["method"],
        self._route_path("tail"),
        params=params,
    )


def _collector_delete(self: CollectorClient, **params: Any) -> dict:
    reason = params.get("reason")
    body = {"reason": reason} if isinstance(reason, str) and reason.strip() else None
    event_id = params.get("event_id") or params.get("id")
    if event_id:
        return _collector_request(
            self,
            COLLECTOR_ROUTES["delete_event"]["method"],
            self._route_path("delete_event", _collector_path("events", event_id)),
            body=body,
        )
    tenant_id = params.get("tenant_id")
    if tenant_id:
        return _collector_request(
            self,
            COLLECTOR_ROUTES["delete_by_tenant"]["method"],
            self._route_path("delete_by_tenant", _collector_path("events", "by-tenant", tenant_id)),
            body=body,
        )
    user_id = params.get("user_id")
    if user_id:
        return _collector_request(
            self,
            COLLECTOR_ROUTES["delete_by_user"]["method"],
            self._route_path("delete_by_user", _collector_path("events", "by-user", user_id)),
            body=body,
        )
    raise ValueError("delete requires one of: event_id/id, tenant_id, user_id")


def _collector_replay(self: CollectorClient, **params: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["replay"]["method"],
        self._route_path("replay"),
        body=params,
    )


def _collector_dlq_list(self: CollectorClient, **params: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["dlq_list"]["method"],
        self._route_path("dlq_list"),
        params=params,
    )


def _collector_dlq_read(self: CollectorClient, dlq_id: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["dlq_read"]["method"],
        self._route_path("dlq_read", _collector_path("dlq", dlq_id)),
    )


def _collector_dlq_replay(self: CollectorClient, dlq_id: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["dlq_replay"]["method"],
        self._route_path("dlq_replay", _collector_path("dlq", dlq_id, "replay")),
    )


def _collector_dlq_replay_all(self: CollectorClient) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["dlq_replay_all"]["method"],
        self._route_path("dlq_replay_all"),
    )


def _collector_keys_create(self: CollectorClient, **params: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["keys_create"]["method"],
        self._route_path("keys_create"),
        body=params,
    )


def _collector_keys_revoke(self: CollectorClient, key_id: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["keys_revoke"]["method"],
        self._route_path("keys_revoke", _collector_path("keys", key_id)),
    )


def _collector_keys_rotate(self: CollectorClient, key_id: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["keys_rotate"]["method"],
        self._route_path("keys_rotate", _collector_path("keys", key_id, "rotate")),
    )


def _collector_sinks_list(self: CollectorClient) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["sinks_list"]["method"],
        self._route_path("sinks_list"),
    )


def _collector_sinks_test(self: CollectorClient, name: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["sinks_test"]["method"],
        self._route_path("sinks_test", _collector_path("sinks", name, "test")),
    )


def _collector_policy_validate(self: CollectorClient, policy: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["policy_validate"]["method"],
        self._route_path("policy_validate"),
        policy,
    )


def _collector_schema_check(self: CollectorClient, event: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["schema_check"]["method"],
        self._route_path("schema_check"),
        event,
    )


def _collector_schema_publish(self: CollectorClient, schema: Any) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["schema_publish"]["method"],
        self._route_path("schema_publish"),
        schema,
    )


def _collector_retention_apply(self: CollectorClient, policy: Any = None) -> dict:
    return _collector_request(
        self,
        COLLECTOR_ROUTES["retention_apply"]["method"],
        self._route_path("retention_apply"),
        body=policy or {},
    )
