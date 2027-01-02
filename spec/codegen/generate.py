#!/usr/bin/env python3
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from emitters.conformance import render_conformance_manifest
from emitters.contract_json import render_contract_json
from emitters.cortex_contract import (
    render_cortex_contract_json,
    render_go_cortex_contract,
    render_python_cortex_contract,
    render_rust_cortex_contract,
    render_typescript_cortex_contract,
)
from emitters.go import render_go_contract
from emitters.python import render_python_contract
from emitters.rust import render_rust_contract, render_rust_sdk_contract
from emitters.typescript import render_typescript_contract, render_typescript_event_contract
from model import build_contract, build_cortex_contract, first_existing, load_json


def format_go_source(source: str) -> str:
    try:
        return subprocess.run(
            ["gofmt"],
            input=source,
            text=True,
            check=True,
            capture_output=True,
        ).stdout
    except FileNotFoundError as exc:
        raise SystemExit(
            "error: gofmt is required to generate the Go contract; install Go and ensure gofmt is on PATH"
        ) from exc


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--spec-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--check", action="store_true", help="Verify generated artifacts are up-to-date without writing")
    args = parser.parse_args()

    spec_root = Path(args.spec_root).resolve()
    loza_contract = build_contract(spec_root)
    cortex_contract = build_cortex_contract(spec_root)
    event_schema = load_json(
        first_existing(
            spec_root / "schemas" / "json" / "event.schema.json",
            spec_root / "schema" / "event.schema.json",
        )
    )

    python_contract = render_python_contract(loza_contract)
    python_cortex_contract = render_python_cortex_contract(cortex_contract)
    typescript_contract = render_typescript_contract(loza_contract)
    typescript_cortex_contract = render_typescript_cortex_contract(cortex_contract)
    rust_cortex_contract = render_rust_cortex_contract(cortex_contract)
    # spec/conformance/manifest.json is the canonical hand-maintained input for
    # fixtures (see model.build_contract). Never emit to it here: doing so makes
    # the generator overwrite its own source of truth, destroys direct edits,
    # and turns --check into a tautology. Only generated/ paths are outputs.
    outputs = {
        spec_root / "generated" / "conformance_manifest.json": render_conformance_manifest(loza_contract),
        spec_root / "generated" / "contract" / "loza-contract.json": render_contract_json(loza_contract),
        spec_root / "generated" / "contract" / "cortex-contract.json": render_cortex_contract_json(cortex_contract),
        spec_root / "generated" / "contract" / "conformance_manifest.json": render_conformance_manifest(loza_contract),
        spec_root / "generated" / "go" / "contract" / "contract.go": format_go_source(
            render_go_contract(loza_contract)
        ),
        spec_root / "generated" / "go" / "contract" / "cortex_contract.go": format_go_source(
            render_go_cortex_contract(cortex_contract, package="contract")
        ),
        spec_root / "generated" / "python" / "loza_contract.py": python_contract,
        spec_root / "generated" / "python" / "cortex_contract.py": python_cortex_contract,
        spec_root / "generated" / "rust" / "contract.rs": render_rust_contract(loza_contract),
        spec_root / "generated" / "rust" / "cortex_contract.rs": rust_cortex_contract,
        spec_root / "generated" / "typescript" / "event.ts": render_typescript_event_contract(event_schema),
        spec_root / "generated" / "typescript" / "spec-contract.ts": typescript_contract,
        spec_root / "generated" / "typescript" / "cortex-contract.ts": typescript_cortex_contract,
    }
    sdk_contract = spec_root.parent / "sdks" / "py" / "src" / "loza_contract.py"
    if sdk_contract.parent.is_dir():
        outputs[sdk_contract] = python_contract
    py_cortex_contract = spec_root.parent / "sdks" / "py" / "src" / "loza" / "cortex" / "contract.py"
    if py_cortex_contract.parent.is_dir():
        outputs[py_cortex_contract] = python_cortex_contract
    go_cortex_contract = spec_root.parent / "sdks" / "go" / "src" / "cortex" / "cortex_contract_gen.go"
    if go_cortex_contract.parent.is_dir():
        outputs[go_cortex_contract] = format_go_source(
            render_go_cortex_contract(cortex_contract, package="cortex")
        )
    js_sdk_contract = spec_root.parent / "sdks" / "js" / "src" / "generated" / "spec-contract.ts"
    if js_sdk_contract.parent.is_dir():
        outputs[js_sdk_contract] = typescript_contract
        outputs[js_sdk_contract.parent / "cortex-contract.ts"] = typescript_cortex_contract
    rs_sdk_contract = spec_root.parent / "sdks" / "rs" / "src" / "generated" / "spec_contract.rs"
    if rs_sdk_contract.parent.is_dir():
        outputs[rs_sdk_contract] = render_rust_sdk_contract(loza_contract)
        outputs[rs_sdk_contract.parent / "cortex_contract.rs"] = rust_cortex_contract

    failed = False
    stale_count = 0
    
    for path, content in outputs.items():
        if args.check:
            if not path.exists():
                print(f"missing generated artifact: {path}")
                failed = True
                stale_count += 1
            elif path.read_text(encoding="utf-8") != content:
                print(f"stale generated artifact: {path}")
                failed = True
                stale_count += 1
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")

    if args.check:
        if failed:
            # Echo the script path exactly as it was invoked so the suggested
            # command works from the repository root and from `spec/`, the
            # working directory used by CI and the release documentation.
            print(f"\n{stale_count} generated artifact(s) are out of date. Run: python {sys.argv[0]}")
        else:
            print("✓ all generated artifacts are up-to-date")

    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
