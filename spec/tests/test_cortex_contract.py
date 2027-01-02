import json
import sys
from pathlib import Path

SPEC_ROOT = Path(__file__).resolve().parents[1]
CODEGEN_DIR = SPEC_ROOT / "codegen"
if str(CODEGEN_DIR) not in sys.path:
    sys.path.insert(0, str(CODEGEN_DIR))

from model import build_cortex_contract  # noqa: E402


def test_cortex_contract_withdraws_unpublished_schema_references():
    contract = build_cortex_contract(SPEC_ROOT)
    assert contract["schemas"] == {}

    generated = json.loads(
        (SPEC_ROOT / "generated" / "contract" / "cortex-contract.json").read_text(encoding="utf-8")
    )
    assert generated["schemas"] == contract["schemas"]


def test_cortex_contract_encodes_canonical_http_contract():
    generated = json.loads(
        (SPEC_ROOT / "generated" / "contract" / "cortex-contract.json").read_text(encoding="utf-8")
    )
    assert generated["auth"]["default_header"] == "X-API-Key"
    assert generated["auth"]["bearer_header"] == "Authorization"
    assert generated["auth"]["bearer_prefix"] == "Bearer "
    assert generated["transport"]["default_timeout_ms"] == 10000
    assert generated["transport"]["max_response_bytes"] == 10 * 1024 * 1024
    assert generated["probes"]["health"]["path"] == "/healthz"
    assert generated["probes"]["health"]["expected_body"] == "OK"
    assert generated["probes"]["ready"]["path"] == "/readyz"
    assert generated["probes"]["ready"]["expected_status_field"] == "ready"
    assert generated["methods"]["reconstruct_incident"]["query_params"] == ["mode"]
    assert generated["methods"]["service_graph"]["query_params"] == ["depth"]
    assert generated["methods"]["incident_graph"]["query_params"] == ["depth"]
