#!/usr/bin/env python3
"""Verify LOZA Cortex documentation, Compose config, and examples against Go source.

Checks performed (zero third-party runtime dependencies):
1. Parses all registered HTTP routes from ``cortex/internal/api/server.go`` and
   verifies every route appears in ``cortex/docs/api-reference.md``,
   ``cortex/README.md``, and ``skills/loza-cortex.md``.
2. Parses top-level YAML sections from ``cortex/configs/loza-cortex.defaults.yaml``
   and verifies ``skills/loza-cortex.md`` documents every section.
3. Validates ``cortex/configs/docker-compose.yml`` so every relative host volume
   mount exists under ``cortex/configs/`` and every ``:?``-required environment
   variable appears in the ``cortex/README.md`` Compose command.
4. Validates ``docker run`` commands for ``astraive/loza-cortex`` in ``README.md``
   so local commands pass ``--dev`` with ``CORTEX_STORAGE_BACKEND=duckdb`` or
   set ``CORTEX_API_KEYS``.
5. Verifies ``cortex/docs/examples/README.md`` documents
   ``CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false``.

Exit status is 0 when all checks pass, 1 otherwise.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

SERVER_GO_REL = "cortex/internal/api/server.go"
DEFAULTS_YAML_REL = "cortex/configs/loza-cortex.defaults.yaml"
COMPOSE_YAML_REL = "cortex/configs/docker-compose.yml"
ROUTE_DOC_FILES = (
    "cortex/docs/api-reference.md",
    "cortex/README.md",
    "skills/loza-cortex.md",
)
SKILL_DOC_REL = "skills/loza-cortex.md"
ROOT_README_REL = "README.md"
CORTEX_README_REL = "cortex/README.md"
EXAMPLES_README_REL = "cortex/docs/examples/README.md"

HTTP_METHODS = ("GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS")


def _extract_brace_block(text: str, start_idx: int) -> str:
    """Return substring from the opening '{' at/after start_idx to its matching '}'."""
    open_idx = text.find("{", start_idx)
    if open_idx == -1:
        return ""
    depth = 0
    in_str: str | None = None
    escaped = False
    for idx in range(open_idx, len(text)):
        ch = text[idx]
        if in_str:
            if escaped:
                escaped = False
            elif ch == "\\" and in_str == '"':
                escaped = True
            elif ch == in_str:
                in_str = None
            continue
        if ch in ('"', "`"):
            in_str = ch
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[open_idx : idx + 1]
    return text[open_idx:]


def _iter_fenced_blocks(text: str) -> list[tuple[str, int, str]]:
    """Return list of (lang, start_lineno, content) for Markdown fenced code blocks."""
    blocks: list[tuple[str, int, str]] = []
    lines = text.splitlines()
    in_block = False
    fence = ""
    lang = ""
    start_line = 0
    buf: list[str] = []

    for idx, line in enumerate(lines, 1):
        stripped = line.lstrip()
        if not in_block:
            match = re.match(r"^(`{3,}|~{3,})\s*([a-zA-Z0-9_-]*)", stripped)
            if match:
                in_block = True
                fence = match.group(1)
                lang = match.group(2).lower()
                start_line = idx + 1
                buf = []
        else:
            if stripped.startswith(fence) and stripped.strip(fence[0]).strip() == "":
                blocks.append((lang, start_line, "\n".join(buf)))
                in_block = False
                fence = ""
                lang = ""
                buf = []
            else:
                buf.append(line)
    return blocks


def _join_shell_continuations(content: str, start_lineno: int) -> list[tuple[int, str]]:
    """Join backslash-continued lines, tracking the starting line number of each statement."""
    statements: list[tuple[int, str]] = []
    cur_lines: list[str] = []
    cur_start = start_lineno

    for offset, raw_line in enumerate(content.splitlines()):
        lineno = start_lineno + offset
        stripped = raw_line.strip()
        if not cur_lines:
            if not stripped or stripped.startswith("#"):
                continue
            cur_start = lineno
        if stripped.endswith("\\"):
            cur_lines.append(stripped[:-1].rstrip())
        else:
            cur_lines.append(stripped)
            statements.append((cur_start, " ".join(cur_lines)))
            cur_lines = []
    if cur_lines:
        statements.append((cur_start, " ".join(cur_lines)))
    return statements


def _normalize_route_path(path: str) -> str:
    """Normalize a route path by stripping query strings and canonicalizing {param} names."""
    clean = path.split("?", 1)[0].strip()
    if len(clean) > 1:
        clean = clean.rstrip("/")
    return re.sub(r"\{[^}]+\}", "{param}", clean)


def extract_routes(root: Path) -> list[tuple[str, str]]:
    """Extract registered (METHOD, path) routes from cortex/internal/api/server.go."""
    server_path = root / SERVER_GO_REL
    text = server_path.read_text(encoding="utf-8")
    router_match = re.search(r"func\s+\([^)]+\)\s+Router\s*\(\s*\)[^{]*\{", text)
    if not router_match:
        return []
    body = _extract_brace_block(text, router_match.end() - 1)

    routes: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    method_map = {
        "Get": "GET",
        "Post": "POST",
        "Put": "PUT",
        "Delete": "DELETE",
        "Patch": "PATCH",
        "Head": "HEAD",
        "Options": "OPTIONS",
        "Handle": "ANY",
    }
    pattern = re.compile(
        r'\b(?:r|rg)(?:\.With\([^)]*\))?\.(Get|Post|Put|Delete|Patch|Head|Options|Handle)\(\s*"([^"]+)"'
    )
    for match in pattern.finditer(body):
        method = method_map[match.group(1)]
        path = match.group(2)
        key = (method, path)
        if key not in seen:
            seen.add(key)
            routes.append(key)
    return routes


def extract_documented_routes(text: str) -> set[tuple[str, str]]:
    """Extract (METHOD, normalized_path) pairs documented in a Markdown file."""
    found: set[tuple[str, str]] = set()
    methods_alt = "|".join(HTTP_METHODS)

    # 1. `METHOD /path` (e.g., `GET /healthz`, `### POST /alerts/monitors/{monitor_id}/test`)
    method_path_re = re.compile(rf"\b({methods_alt})\s+(/[a-zA-Z0-9_./{{}}-]+(?:\?[^\s`)]*)?)")
    for match in method_path_re.finditer(text):
        found.add((match.group(1), _normalize_route_path(match.group(2))))

    # 2. Markdown table rows: `| `/path` | METHOD | ... |` or `| METHOD | `/path` | ... |`
    table_path_first_re = re.compile(
        rf"^\|\s*`?(/[a-zA-Z0-9_./{{}}-]+)`?\s*\|\s*`?({methods_alt})`?\s*\|",
        re.MULTILINE,
    )
    for match in table_path_first_re.finditer(text):
        found.add((match.group(2), _normalize_route_path(match.group(1))))

    table_method_first_re = re.compile(
        rf"^\|\s*`?({methods_alt})`?\s*\|\s*`?(/[a-zA-Z0-9_./{{}}-]+)`?\s*\|",
        re.MULTILINE,
    )
    for match in table_method_first_re.finditer(text):
        found.add((match.group(1), _normalize_route_path(match.group(2))))

    return found


def check_routes(root: Path) -> list[str]:
    """Verify every HTTP route in server.go is documented in all target Cortex docs."""
    errors: list[str] = []
    server_path = root / SERVER_GO_REL
    if not server_path.is_file():
        return [f"{SERVER_GO_REL}: source file not found"]

    routes = extract_routes(root)
    if not routes:
        return [f"{SERVER_GO_REL}: no HTTP routes extracted from Router()"]

    for rel in ROUTE_DOC_FILES:
        doc_path = root / rel
        if not doc_path.is_file():
            errors.append(f"{rel}: documentation file not found")
            continue
        documented = extract_documented_routes(doc_path.read_text(encoding="utf-8"))
        documented_paths = {p for _, p in documented}
        for method, path in routes:
            norm = _normalize_route_path(path)
            if method == "ANY":
                if norm not in documented_paths:
                    errors.append(f"{rel}: missing documented route {path}")
            else:
                if (method, norm) not in documented:
                    errors.append(f"{rel}: missing documented route {method} {path}")
    return errors


def extract_config_sections(root: Path) -> list[str]:
    """Extract top-level YAML keys from cortex/configs/loza-cortex.defaults.yaml."""
    yaml_path = root / DEFAULTS_YAML_REL
    sections: list[str] = []
    for raw_line in yaml_path.read_text(encoding="utf-8").splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        if raw_line[0].isspace():
            continue
        match = re.match(r"^([a-zA-Z0-9_]+)\s*:", raw_line)
        if match:
            sections.append(match.group(1))
    return sections


def check_config_sections(root: Path) -> list[str]:
    """Verify every top-level section in loza-cortex.defaults.yaml is documented in skills/loza-cortex.md."""
    errors: list[str] = []
    yaml_path = root / DEFAULTS_YAML_REL
    if not yaml_path.is_file():
        return [f"{DEFAULTS_YAML_REL}: config defaults file not found"]

    sections = extract_config_sections(root)
    if not sections:
        return [f"{DEFAULTS_YAML_REL}: no top-level config sections extracted"]

    skill_path = root / SKILL_DOC_REL
    if not skill_path.is_file():
        return [f"{SKILL_DOC_REL}: documentation file not found"]

    skill_text = skill_path.read_text(encoding="utf-8")
    for section in sections:
        if f"`{section}`" not in skill_text:
            errors.append(
                f"{SKILL_DOC_REL}: missing top-level config section `{section}` "
                f"(defined in {DEFAULTS_YAML_REL})"
            )
    return errors


def extract_compose_mounts_and_env_vars(
    compose_text: str,
) -> tuple[list[tuple[int, str]], set[str]]:
    """Extract relative host volume mounts and `:?`-required env vars from docker-compose.yml."""
    relative_mounts: list[tuple[int, str]] = []
    in_volumes_list = False
    volumes_indent = -1

    for lineno, raw_line in enumerate(compose_text.splitlines(), 1):
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(raw_line) - len(raw_line.lstrip(" "))
        if in_volumes_list:
            if indent <= volumes_indent:
                in_volumes_list = False
            elif stripped.startswith("- "):
                entry = stripped[2:].strip().strip("'\"")
                host_part = entry.split(":", 1)[0].strip()
                if host_part.startswith("./") or host_part.startswith("../"):
                    relative_mounts.append((lineno, host_part))
                continue
        if stripped == "volumes:" and indent > 0:
            in_volumes_list = True
            volumes_indent = indent

    required_env_vars = set(re.findall(r"\$\{([A-Z0-9_]+):\?[^}]*\}", compose_text))
    return relative_mounts, required_env_vars


def check_compose(root: Path) -> list[str]:
    """Validate docker-compose.yml relative mounts and cortex/README.md Compose env vars."""
    errors: list[str] = []
    compose_path = root / COMPOSE_YAML_REL
    if not compose_path.is_file():
        return [f"{COMPOSE_YAML_REL}: file not found"]

    compose_dir = compose_path.parent
    mounts, required_vars = extract_compose_mounts_and_env_vars(
        compose_path.read_text(encoding="utf-8")
    )

    for lineno, host_path in mounts:
        resolved = (compose_dir / host_path).resolve()
        if not resolved.exists():
            errors.append(
                f"{COMPOSE_YAML_REL}:{lineno}: relative volume mount {host_path!r} "
                f"does not exist under {compose_dir.relative_to(root)}"
            )

    cortex_readme = root / CORTEX_README_REL
    if not cortex_readme.is_file():
        errors.append(f"{CORTEX_README_REL}: documentation file not found")
        return errors

    compose_blocks: list[tuple[int, str]] = []
    for lang, start_line, content in _iter_fenced_blocks(
        cortex_readme.read_text(encoding="utf-8")
    ):
        if lang not in ("", "bash", "sh", "shell", "console"):
            continue
        joined = "\n".join(stmt for _, stmt in _join_shell_continuations(content, start_line))
        if re.search(r"\bdocker\s+compose\b|\bdocker-compose\b", joined):
            compose_blocks.append((start_line, joined))

    if not compose_blocks:
        errors.append(
            f"{CORTEX_README_REL}: no `docker compose` command block found"
        )
        return errors

    for var in sorted(required_vars):
        if not any(re.search(rf"\b{re.escape(var)}\b", blk) for _, blk in compose_blocks):
            errors.append(
                f"{CORTEX_README_REL}: Compose command is missing required env var {var!r} "
                f"(required via `:?` in {COMPOSE_YAML_REL})"
            )

    return errors


def check_root_readme_docker_run(root: Path) -> list[str]:
    """Validate README.md docker run commands for astraive/loza-cortex."""
    errors: list[str] = []
    readme_path = root / ROOT_README_REL
    if not readme_path.is_file():
        return [f"{ROOT_README_REL}: documentation file not found"]

    found_commands = 0
    for lang, start_line, content in _iter_fenced_blocks(
        readme_path.read_text(encoding="utf-8")
    ):
        if lang not in ("", "bash", "sh", "shell", "console"):
            continue
        for stmt_line, stmt in _join_shell_continuations(content, start_line):
            if "docker run" not in stmt or "astraive/loza-cortex" not in stmt:
                continue
            found_commands += 1
            has_dev_duckdb = bool(
                re.search(r"(?:^|\s)--dev(?:\s|$)", stmt)
                and re.search(r"\bCORTEX_STORAGE_BACKEND=duckdb\b", stmt)
            )
            has_api_keys = bool(re.search(r"\bCORTEX_API_KEYS(?:=|\s|$)", stmt))
            if not (has_dev_duckdb or has_api_keys):
                errors.append(
                    f"{ROOT_README_REL}:{stmt_line}: `docker run` for astraive/loza-cortex "
                    "must pass `--dev` with `CORTEX_STORAGE_BACKEND=duckdb` or set `CORTEX_API_KEYS`"
                )

    if found_commands == 0:
        errors.append(
            f"{ROOT_README_REL}: no `docker run` command found for astraive/loza-cortex"
        )
    return errors


def check_examples_readme(root: Path) -> list[str]:
    """Verify cortex/docs/examples/README.md documents CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false."""
    examples_path = root / EXAMPLES_README_REL
    if not examples_path.is_file():
        return [f"{EXAMPLES_README_REL}: documentation file not found"]
    text = examples_path.read_text(encoding="utf-8")
    if "CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false" not in text:
        return [
            f"{EXAMPLES_README_REL}: must document `CORTEX_COLLECTOR_SOURCE_OF_TRUTH=false` "
            "for standalone/example ingestion"
        ]
    return []


def check_docs(root: Path) -> list[str]:
    """Run all Cortex documentation drift checks against ``root``."""
    errors: list[str] = []
    errors.extend(check_routes(root))
    errors.extend(check_config_sections(root))
    errors.extend(check_compose(root))
    errors.extend(check_root_readme_docker_run(root))
    errors.extend(check_examples_readme(root))
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=REPO_ROOT,
        help="repository root (default: parent of this script's directory)",
    )
    args = parser.parse_args(argv)

    errors = check_docs(args.root)
    if errors:
        print("FAIL: Cortex docs drift check")
        for error in errors:
            print(f"  - {error}")
        return 1

    print("OK: Cortex documentation, Compose config, and examples match Go source")
    return 0


if __name__ == "__main__":
    sys.exit(main())
