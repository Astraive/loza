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
