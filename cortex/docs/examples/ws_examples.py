#!/usr/bin/env python3
"""Runnable WebSocket RPC examples for LOZA Cortex (standard library only).

Connects to ``ws://localhost:9312/ws`` (or ``CORTEX_URL``) and exercises all
six WebSocket actions implemented in ``cortex/internal/api/websocket.go``:
  - healthz
  - ingest_event (requires writer role when auth is enabled)
  - reconstruct
  - service_graph
  - incident_graph
  - graphql
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import secrets
import socket
import ssl
import struct
import sys
import time
from datetime import datetime, timezone
from urllib.parse import urlparse

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class MinimalWSClient:
    """Minimal RFC 6455 text-frame client using Python's standard library."""

    def __init__(self, url: str, api_key: str = "", timeout: float = 10.0) -> None:
        parsed = urlparse(url)
        if parsed.scheme not in ("ws", "wss", "http", "https"):
            raise ValueError(f"unsupported URL scheme: {parsed.scheme!r}")
        use_tls = parsed.scheme in ("wss", "https")
        host = parsed.hostname or "localhost"
        port = parsed.port or (443 if use_tls else 80)
        path = parsed.path or "/ws"
        if not path.endswith("/ws"):
            path = path.rstrip("/") + "/ws"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        raw_sock = socket.create_connection((host, port), timeout=timeout)
        if use_tls:
            ctx = ssl.create_default_context()
            self.sock = ctx.wrap_socket(raw_sock, server_hostname=host)
        else:
            self.sock = raw_sock

        key = base64.b64encode(secrets.token_bytes(16)).decode("ascii")
        expected_accept = base64.b64encode(
            hashlib.sha1((key + WS_GUID).encode("ascii")).digest()
        ).decode("ascii")

        headers = [
            f"GET {path} HTTP/1.1",
            f"Host: {host}:{port}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {key}",
            "Sec-WebSocket-Version: 13",
        ]
        if api_key:
            headers.append(f"Authorization: Bearer {api_key}")
        handshake = ("\r\n".join(headers) + "\r\n\r\n").encode("ascii")
        self.sock.sendall(handshake)

        response = b""
        while b"\r\n\r\n" not in response:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("connection closed during WebSocket handshake")
            response += chunk
        header_block, self._buf = response.split(b"\r\n\r\n", 1)
        lines = header_block.decode("iso-8859-1").split("\r\n")
        if not lines or " 101 " not in lines[0]:
            raise RuntimeError(f"WebSocket handshake rejected: {lines[0] if lines else ''}")
        accept_ok = any(
            line.lower().startswith("sec-websocket-accept:")
            and line.split(":", 1)[1].strip() == expected_accept
            for line in lines[1:]
        )
        if not accept_ok:
            raise RuntimeError("invalid Sec-WebSocket-Accept header")

    def _recv_exact(self, n: int) -> bytes:
        while len(self._buf) < n:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise RuntimeError("unexpected EOF reading WebSocket frame")
            self._buf += chunk
        out, self._buf = self._buf[:n], self._buf[n:]
        return out

    def send_json(self, payload: dict) -> None:
        data = json.dumps(payload).encode("utf-8")
        mask = secrets.token_bytes(4)
        length = len(data)
        header = bytearray([0x81])  # FIN + text frame
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        self.sock.sendall(bytes(header) + mask + masked)

    def recv_json(self) -> dict:
        message = bytearray()
        while True:
            b1, b2 = self._recv_exact(2)
            fin = bool(b1 & 0x80)
            opcode = b1 & 0x0F
            masked = bool(b2 & 0x80)
            length = b2 & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._recv_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._recv_exact(8))[0]
            mask_key = self._recv_exact(4) if masked else b""
            payload = self._recv_exact(length)
            if masked:
                payload = bytes(b ^ mask_key[i % 4] for i, b in enumerate(payload))

            if opcode == 0x8:  # close
                raise RuntimeError("server closed WebSocket connection")
            if opcode == 0x9:  # ping -> send pong
                self.sock.sendall(bytes([0x8A, 0x80]) + secrets.token_bytes(4))
                continue
            if opcode in (0x1, 0x0):  # text or continuation
                message.extend(payload)
                if fin:
                    return json.loads(message.decode("utf-8"))

    def close(self) -> None:
        try:
            self.sock.sendall(bytes([0x88, 0x80]) + secrets.token_bytes(4))
        except OSError:
            pass
        self.sock.close()


def call_action(ws: MinimalWSClient, req: dict) -> dict:
    ws.send_json(req)
    resp = ws.recv_json()
    if resp.get("type") not in ("result", "error"):
        raise AssertionError(f"unexpected WebSocketResponse frame: {resp!r}")
    return resp


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--url",
        default=os.environ.get("CORTEX_URL", "http://localhost:9312"),
        help="Cortex HTTP or WS base URL (default: http://localhost:9312)",
    )
    parser.add_argument(
        "--api-key",
        default=os.environ.get("CORTEX_API_KEY", ""),
        help="Optional Bearer API key",
    )
    parser.add_argument(
        "--incident-id",
        default=os.environ.get("INCIDENT_ID", "inc-001"),
        help="Incident ID for reconstruct, incident_graph, and graphql actions",
    )
    parser.add_argument(
        "--service",
        default=os.environ.get("SERVICE_NAME", "payment-service"),
        help="Service name for ingest_event and service_graph actions",
    )
    parser.add_argument(
        "--require-incident",
        action="store_true",
        help="Require reconstruct and incident_graph to return type=result",
    )
    args = parser.parse_args()

    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    event_id = f"evt-ws-example-{int(time.time())}"

    ws = MinimalWSClient(args.url, api_key=args.api_key)
    try:
        # 1. healthz
        resp = call_action(ws, {"action": "healthz"})
        print("1. healthz ->", json.dumps(resp))
        assert resp["type"] == "result" and resp["data"]["status"] == "OK", resp

        # 2. ingest_event (requires writer role when auth is enabled, and
        # CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false for direct standalone writes)
        resp = call_action(
            ws,
            {
                "action": "ingest_event",
                "event": {
                    "id": event_id,
                    "kind": "http",
                    "service": args.service,
                    "timestamp": now_utc,
                    "incident_id": args.incident_id,
                    "attrs": {"status_code": 500},
                },
            },
        )
        print("2. ingest_event ->", json.dumps(resp))
        if resp["type"] != "result" or resp.get("data", {}).get("status") != "accepted":
            err_msg = str(resp.get("error", ""))
            hint = ""
            if "read-only" in err_msg.lower() or "collector" in err_msg.lower():
                hint = (
                    " (Hint: start Cortex with CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false "
                    "for standalone direct ingestion)"
                )
            raise AssertionError(f"ingest_event failed: {resp!r}{hint}")

        # 3. reconstruct
        resp = call_action(
            ws,
            {
                "action": "reconstruct",
                "incident_id": args.incident_id,
                "mode": "fast",
            },
        )
        print("3. reconstruct ->", json.dumps(resp))
        if args.require_incident:
            assert resp["type"] == "result", resp
            assert "incident_id" in resp["data"], resp

        # 4. service_graph
        resp = call_action(
            ws,
            {
                "action": "service_graph",
                "service": args.service,
                "depth": 3,
            },
        )
        print("4. service_graph ->", json.dumps(resp))
        assert resp["type"] == "result", resp

        # 5. incident_graph
        resp = call_action(
            ws,
            {
                "action": "incident_graph",
                "incident_id": args.incident_id,
                "depth": 3,
            },
        )
        print("5. incident_graph ->", json.dumps(resp))
        if args.require_incident:
            assert resp["type"] == "result", resp

        # 6. graphql
        resp = call_action(
            ws,
            {
                "action": "graphql",
                "query": "query GetIncident($id: ID!) { incident(id: $id) { id status severity } }",
                "variables": {"id": args.incident_id},
                "operationName": "GetIncident",
            },
        )
        print("6. graphql ->", json.dumps(resp))
        assert resp["type"] == "result", resp
    finally:
        ws.close()

    print("All WebSocket RPC examples completed successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
