import json
import os
import runpy
import shlex
import sys
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

repo_root = Path(__file__).resolve().parents[2]
spec_dir = repo_root / "spec"
sys.path.insert(0, str(spec_dir))

from services.schema_service import SchemaServiceHandler

healthcheck = runpy.run_path(
    str(spec_dir / "docker" / "schema-service" / "healthcheck.py"),
    run_name="schema_service_healthcheck",
)


class TestSchemaServiceImageHealthcheck(unittest.TestCase):
    def test_default_image_port_matches_healthcheck_and_is_healthy(self):
        dockerfile = (spec_dir / "docker" / "schema-service" / "Dockerfile").read_text(encoding="utf-8")
        lines = dockerfile.splitlines()
        exposed_port = shlex.split(next(line for line in lines if line.startswith("EXPOSE ")))[1]
        command = json.loads(next(line.removeprefix("CMD ") for line in lines if line.startswith("CMD ")))
        healthcheck_command = next(line for line in lines if line.startswith("HEALTHCHECK "))
        default_port = healthcheck["DEFAULT_PORT"]

        self.assertEqual(exposed_port, default_port)
        self.assertIn("--port", command)
        self.assertEqual(command[command.index("--port") + 1], default_port)
        self.assertIn("healthcheck.py", healthcheck_command)

        server = ThreadingHTTPServer(("127.0.0.1", 0), SchemaServiceHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with patch.dict(os.environ, {
                "SCHEMA_SERVICE_HOST": "127.0.0.1",
                "SCHEMA_SERVICE_PORT": str(server.server_port),
            }):
                self.assertEqual(healthcheck["main"](), 0)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
