#!/usr/bin/env python3
"""Verify LOZA CLI documentation against Go CLI source code and LQL syntax.

Checks performed (zero third-party runtime dependencies):
1. Extracts global flags, valid --output formats, CommandMaturity, dispatched
   commands, subcommands, command flags, YAML config keys, and CLI environment
   variables directly from Go source under ``cli/internal/``.
2. Validates every ``loza`` (and ``go run ./cmd/loza``) invocation in fenced
   code blocks across CLI guides, references, and skills against the extracted
   CLI contract.
3. Validates the ``## CLI Command Maturity`` table in ``README.md`` against
   ``CommandMaturity`` in ``cli/internal/cli/root.go``.
4. Validates that ``cli/docs/commands.md`` and ``cli/docs/command-reference.md``
   cover all shipped commands, document only real global flags, and use only
   valid CLI config keys and environment variables.
5. Validates LQL queries (from ``loza query -q`` without ``--raw-sql`` and
   ``lql`` code fences) using a built-in LQL pipeline syntax check, plus the
   ``lql check`` binary when available (via ``--lql-bin``, ``LQL_BIN``, or
   ``PATH``).

Exit status is 0 when all checks pass, 1 otherwise.
"""

from __future__ import annotations

import argparse
import os
import re
import shlex
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

DEFAULT_DOC_FILES = (
    "README.md",
    "docs/getting-started.md",
    "cli/docs/getting-started.md",
    "cli/docs/command-reference.md",
    "cli/docs/commands.md",
    "skills/loza-cli.md",
)

CLI_CONFIG_DOC_FILES = (
    "cli/docs/getting-started.md",
    "cli/docs/command-reference.md",
)

LQL_STAGE_KEYWORDS = (
    "where",
    "summarize",
    "project",
    "extend",
    "sort",
    "top",
    "limit",
    "offset",
    "distinct",
    "count",
    "take",
)


@dataclass
class CommandSpec:
    name: str
    flags: set[str] = field(default_factory=set)
    subcommands: dict[str, "CommandSpec"] = field(default_factory=dict)
    requires_subcommand: bool = False
    passthrough: bool = False


@dataclass
class CLISpec:
    global_flags: set[str]
    output_formats: set[str]
    output_path_commands: set[str]
    maturity: dict[str, str]
    commands: dict[str, CommandSpec]
    builtin_commands: set[str]
    config_top_keys: set[str]
    config_nested_keys: dict[str, set[str]]
    env_vars: set[str]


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


def _extract_go_functions(text: str) -> dict[str, str]:
    """Return mapping of Go function name -> function body text."""
    funcs: dict[str, str] = {}
    for match in re.finditer(r"^func\s+(?:\([^)]*\)\s*)?(\w+)\s*\([^)]*\)[^{]*\{", text, re.MULTILINE):
        name = match.group(1)
        body = _extract_brace_block(text, match.end() - 1)
        funcs[name] = body
    return funcs


def _extract_flags_from_body(body: str) -> set[str]:
    """Extract CLI flag names defined via Go flag.FlagSet or manual args[i] checks."""
    flags: set[str] = set()
    # fs.String("name", ...), fs.Bool("name", ...), fs.Int("name", ...),
    # fs.Duration("name", ...), fs.Func("name", ...)
    for match in re.finditer(
        r'\b\w+\.(?:String|Bool|Int|Int64|Uint|Uint64|Float64|Duration|Func)\(\s*"([^"]+)"',
        body,
    ):
        name = match.group(1)
        flags.add(f"-{name}" if len(name) == 1 else f"--{name}")
    # fs.StringVar(&x, "name", ...) etc.
    for match in re.finditer(
        r'\b\w+\.(?:StringVar|BoolVar|IntVar|Int64Var|UintVar|Uint64Var|Float64Var|DurationVar)\([^,]+,\s*"([^"]+)"',
        body,
    ):
        name = match.group(1)
        flags.add(f"-{name}" if len(name) == 1 else f"--{name}")
    # Manual arg checks like args[i] == "--file" or args[i] == "-config"
    for match in re.finditer(r'args\[\w+\]\s*==\s*"(--?[a-zA-Z0-9][a-zA-Z0-9_-]*)"', body):
        flags.add(match.group(1))
    return flags


def _extract_switch_cases(body: str, switch_expr_pattern: str) -> list[tuple[list[str], str]]:
    """Extract (case_values, case_body) pairs from a Go switch statement."""
    match = re.search(rf"switch\s+{switch_expr_pattern}\s*\{{", body)
    if not match:
        return []
    switch_block = _extract_brace_block(body, match.end() - 1)
    if not switch_block:
        return []
    inner = switch_block[1:-1]
    # Split top-level case/default clauses (depth 0 relative to switch_block).
    clauses: list[tuple[list[str], str]] = []
    lines = inner.splitlines()
    depth = 0
    current_cases: list[str] | None = None
    current_lines: list[str] = []

    def flush() -> None:
        if current_cases is not None:
            clauses.append((current_cases, "\n".join(current_lines)))

    for line in lines:
        stripped = line.strip()
        if depth == 0 and (stripped.startswith("case ") or stripped.startswith("default:")):
            flush()
            current_lines = []
            if stripped.startswith("case "):
                case_header = stripped.split(":", 1)[0]
                current_cases = re.findall(r'"([^"]+)"', case_header)
                remainder = stripped.split(":", 1)[1] if ":" in stripped else ""
                if remainder.strip():
                    current_lines.append(remainder)
            else:
                current_cases = None
        else:
            if current_cases is not None:
                current_lines.append(line)
        # Update brace depth ignoring string literals simply.
        no_strings = re.sub(r'"(?:\\.|[^"\\])*"|`[^`]*`', "", line)
        depth += no_strings.count("{") - no_strings.count("}")
    flush()
    return clauses


def _extract_top_level_brace_items(block: str) -> list[str]:
    """Return top-level `{ ... }` items inside an outer `{ ... }` slice literal."""
    if not block or not block.startswith("{"):
        return []
    items: list[str] = []
    depth = 0
    in_str: str | None = None
    escaped = False
    item_start = -1
    for idx, ch in enumerate(block):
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
            if depth == 2:
                item_start = idx
        elif ch == "}":
            if depth == 2 and item_start != -1:
                items.append(block[item_start : idx + 1])
                item_start = -1
            depth -= 1
    return items


def _extract_command_registry(root_go: str) -> tuple[dict[str, str], dict[str, str]]:
    """Extract (maturity, command_to_func) from `var commandRegistry = []CommandSpec{...}`."""
    reg_match = re.search(r"var\s+commandRegistry\s*=\s*\[\]CommandSpec\s*\{", root_go)
    if not reg_match:
        return {}, {}
    block = _extract_brace_block(root_go, reg_match.end() - 1)
    maturity: dict[str, str] = {}
    command_to_func: dict[str, str] = {}
    for item in _extract_top_level_brace_items(block):
        name_match = re.search(r'\bName\s*:\s*"([^"]+)"', item)
        if not name_match:
            continue
        name = name_match.group(1)
        hidden = bool(re.search(r"\bHidden\s*:\s*true\b", item))
        mat_match = re.search(r'\bMaturity\s*:\s*"([^"]+)"', item)
        if mat_match and not hidden:
            maturity[name] = mat_match.group(1)
        handler_match = re.search(r"\bHandler\s*:[\s\S]*?commands\.(\w+Command)\b", item)
        if handler_match:
            command_to_func[name] = handler_match.group(1)
    return maturity, command_to_func


def _parse_command_function(
    cmd_name: str,
    fn_name: str,
    funcs: dict[str, str],
    seen: set[str] | None = None,
) -> CommandSpec:
    """Recursively extract subcommands and flags for a command function."""
    spec = CommandSpec(name=cmd_name)
    if seen is None:
        seen = set()
    if fn_name in seen:
        return spec
    seen.add(fn_name)
    body = funcs.get(fn_name, "")
    if not body:
        return spec

    # Check single-subcommand guard pattern: `args[0] != "sample"` or `args[0] != "install"`.
    guard_match = re.search(r'args\[0\]\s*!=\s*"([^"]+)"', body)
    if guard_match:
        sub_name = guard_match.group(1)
        spec.requires_subcommand = True
        sub_spec = CommandSpec(name=sub_name, flags=_extract_flags_from_body(body))
        spec.subcommands[sub_name] = sub_spec
        return spec

    # Check switch on args[0], subArgs[0], or sub.
    cases = (
        _extract_switch_cases(body, r"args\[0\]")
        or _extract_switch_cases(body, r"subArgs\[0\]")
        or _extract_switch_cases(body, r"sub\b")
    )

    if cases:
        # Flags defined before the switch apply to the command (e.g. `delete`, `config`).
        switch_pos = re.search(r"switch\s+(?:args\[0\]|subArgs\[0\]|sub\b)\s*\{", body)
        prefix = body[: switch_pos.start()] if switch_pos else body
        shared_flags = _extract_flags_from_body(prefix)
        spec.flags.update(shared_flags)

        # Requires subcommand unless `len(args) == 0` does not return an error
        # (e.g. `sinks` defaults to `list`, `deploy` runs collector when len(args)==0).
        if re.search(r"if\s+len\((?:args|subArgs)\)\s*==\s*0\s*\{\s*return\s+fmt\.Errorf", prefix):
            spec.requires_subcommand = True

        for case_names, case_body in cases:
            case_flags = _extract_flags_from_body(case_body) | shared_flags
            # Check if case delegates to a local helper function in the same file.
            called_helpers = [
                m.group(1)
                for m in re.finditer(r"\b([A-Za-z_]\w*)\s*\(", case_body)
                if m.group(1) in funcs and m.group(1) != fn_name
            ]
            # Check if case forwards args to external binary (passthrough).
            is_passthrough = bool(
                re.search(
                    r"(?:client\.Run|run)(?:Collector|Worker|Cortex)Command\([^)]*args\[1:\]",
                    case_body,
                )
            )
            for sub_name in case_names:
                sub_spec = CommandSpec(
                    name=sub_name,
                    flags=set(case_flags),
                    passthrough=is_passthrough,
                )
                for helper in called_helpers:
                    helper_body = funcs[helper]
                    if re.search(
                        r"(?:client\.Run|run)(?:Collector|Worker|Cortex)Command\(",
                        helper_body,
                    ) and re.search(r"\bargs\b", helper_body):
                        sub_spec.passthrough = True
                    # Nested subcommands (e.g., `collector config print|validate`, `schema blueprint add|list`).
                    nested = _parse_command_function(sub_name, helper, funcs)
                    sub_spec.flags.update(nested.flags)
                    if nested.subcommands:
                        sub_spec.subcommands.update(nested.subcommands)
                        sub_spec.requires_subcommand = nested.requires_subcommand
                spec.subcommands[sub_name] = sub_spec
        return spec

    # No subcommand switch: all flags belong directly to the command.
    spec.flags.update(_extract_flags_from_body(body))
    # Follow thin alias wrappers like `return TailCommand(ctx, cfg, args)`.
    delegate_match = re.search(r"\breturn\s+(\w+Command)\s*\(", body)
    if delegate_match and delegate_match.group(1) in funcs:
        delegated = _parse_command_function(cmd_name, delegate_match.group(1), funcs, seen)
        spec.flags.update(delegated.flags)
        spec.subcommands.update(delegated.subcommands)
        spec.requires_subcommand = spec.requires_subcommand or delegated.requires_subcommand
        spec.passthrough = spec.passthrough or delegated.passthrough
    return spec


def extract_cli_spec(root: Path) -> CLISpec:
    """Extract the CLI contract from Go source files under ``cli/internal/``."""
    root_go = (root / "cli" / "internal" / "cli" / "root.go").read_text(encoding="utf-8")
    load_go = (root / "cli" / "internal" / "config" / "load.go").read_text(encoding="utf-8")

    # 1. validOutputFormats
    fmt_match = re.search(r"var\s+validOutputFormats\s*=\s*map\[string\]struct\{\}\s*\{", root_go)
    output_formats: set[str] = set()
    if fmt_match:
        block = _extract_brace_block(root_go, fmt_match.end() - 1)
        output_formats = set(re.findall(r'"([^"]+)"\s*:', block))

    # 2. commandUsesOutputPath
    root_funcs = _extract_go_functions(root_go)
    output_path_commands: set[str] = set()
    if "commandUsesOutputPath" in root_funcs:
        for case_names, case_body in _extract_switch_cases(root_funcs["commandUsesOutputPath"], r"tok"):
            if "return true" in case_body:
                output_path_commands.update(case_names)

    # 3. global flags from parseFlagsWithConnection (falling back to parseFlags)
    parse_flags_body = root_funcs.get("parseFlagsWithConnection") or root_funcs.get("parseFlags", "")
    global_flags = _extract_flags_from_body(parse_flags_body)
    # Match manual arg checks like `arg == "--dsn"` or `HasPrefix(arg, "--dsn=")`
    # while skipping rejected flags whose case body returns "is not supported".
    for line in parse_flags_body.splitlines():
        if "--api-key" in line or "--password" in line:
            continue
        for match in re.finditer(r'(?:args\[\w+\]|arg)\s*==\s*"(--?[a-zA-Z0-9][a-zA-Z0-9_-]*)"', line):
            global_flags.add(match.group(1))
        for match in re.finditer(r'HasPrefix\((?:args\[\w+\]|arg),\s*"(--[a-zA-Z0-9_-]+)="@?\)?', line):
            global_flags.add(match.group(1))
    if "--output" not in global_flags and '"--output="' in parse_flags_body:
        global_flags.add("--output")
    global_flags.difference_update({"--api-key", "--password"})

    # 4 & 5. CommandMaturity and dispatched commands from commandRegistry (or legacy switch)
    builtin_commands: set[str] = {"help", "version", "maturity"}
    maturity, command_to_func = _extract_command_registry(root_go)

    if not maturity:
        mat_match = re.search(r"var\s+CommandMaturity\s*=\s*map\[string\]string\s*\{", root_go)
        if mat_match:
            block = _extract_brace_block(root_go, mat_match.end() - 1)
            for cmd, level in re.findall(r'"([^"]+)"\s*:\s*"([^"]+)"', block):
                maturity[cmd] = level

    if not command_to_func:
        run_body = root_funcs.get("Run", "")
        for switch_match in re.finditer(r"switch\s+args\[0\]\s*\{", run_body):
            block = _extract_brace_block(run_body, switch_match.end() - 1)
            for case_names, case_body in _extract_switch_cases(f"switch args[0] {block}", r"args\[0\]"):
                fn_match = re.search(r"commands\.(\w+Command)\(", case_body)
                if fn_match:
                    for name in case_names:
                        command_to_func[name] = fn_match.group(1)

    # 6. Parse all non-test command files in cli/internal/commands/
    all_cmd_funcs: dict[str, str] = {}
    cmd_dir = root / "cli" / "internal" / "commands"
    for go_file in sorted(cmd_dir.glob("*.go")):
        if go_file.name.endswith("_test.go"):
            continue
        all_cmd_funcs.update(_extract_go_functions(go_file.read_text(encoding="utf-8")))

    commands: dict[str, CommandSpec] = {}
    for cmd_name, fn_name in command_to_func.items():
        commands[cmd_name] = _parse_command_function(cmd_name, fn_name, all_cmd_funcs)

    # 7. Config YAML keys from cli/internal/config/load.go
    config_top_keys: set[str] = set()
    config_nested_keys: dict[str, set[str]] = {}
    cfg_match = re.search(r"type\s+Config\s+struct\s*\{", load_go)
    if cfg_match:
        block = _extract_brace_block(load_go, cfg_match.end() - 1)
        for tag in re.findall(r'`yaml:"([^"]+)"`', block):
            config_top_keys.add(tag.split(",")[0])
    cortex_cfg_match = re.search(r"type\s+CortexConfig\s+struct\s*\{", load_go)
    if cortex_cfg_match:
        block = _extract_brace_block(load_go, cortex_cfg_match.end() - 1)
        config_nested_keys["cortex"] = {
            tag.split(",")[0] for tag in re.findall(r'`yaml:"([^"]+)"`', block)
        }

    # 8. Env vars read anywhere in cli/internal/
    env_vars: set[str] = set()
    for go_file in (root / "cli" / "internal").rglob("*.go"):
        if go_file.name.endswith("_test.go"):
            continue
        text = go_file.read_text(encoding="utf-8")
        env_vars.update(re.findall(r'os\.Getenv\(\s*"([^"]+)"\s*\)', text))

    return CLISpec(
        global_flags=global_flags,
        output_formats=output_formats,
        output_path_commands=output_path_commands,
        maturity=maturity,
        commands=commands,
        builtin_commands=builtin_commands,
        config_top_keys=config_top_keys,
        config_nested_keys=config_nested_keys,
        env_vars=env_vars,
    )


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


def _split_shell_segments(stmt: str) -> list[str]:
    """Split a shell statement on unquoted `|`, `&&`, `||`, `;`."""
    segments: list[str] = []
    buf: list[str] = []
    in_quote: str | None = None
    escaped = False
    i = 0
    while i < len(stmt):
        ch = stmt[i]
        if in_quote:
            buf.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\" and in_quote == '"':
                escaped = True
            elif ch == in_quote:
                in_quote = None
            i += 1
            continue
        if ch in ("'", '"'):
            in_quote = ch
            buf.append(ch)
            i += 1
            continue
        # Only treat ` | ` (whitespace-bounded pipe) or `&&` / `;` as command separators
        # so usage syntax like `print|validate` or `<service|incident>` stays intact.
        if stmt[i : i + 2] in ("&&", "||"):
            segments.append("".join(buf).strip())
            buf = []
            i += 2
            continue
        if ch == ";":
            segments.append("".join(buf).strip())
            buf = []
            i += 1
            continue
        if ch == "|" and i > 0 and i + 1 < len(stmt) and stmt[i - 1].isspace() and stmt[i + 1].isspace():
            segments.append("".join(buf).strip())
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    if buf:
        segments.append("".join(buf).strip())
    return [seg for seg in segments if seg]


def _extract_loza_tokens(segment: str) -> list[str] | None:
    """If segment invokes `loza` or `go run ./cmd/loza`, return tokens after the binary."""
    # Remove syntax grouping brackets/parens only outside quotes so shlex can parse usage lines.
    try:
        tokens = shlex.split(segment, comments=True)
    except ValueError:
        # Fallback for usage lines with unbalanced quotes/brackets.
        tokens = segment.split()
    if not tokens:
        return None
    if tokens[0] == "loza":
        return tokens[1:]
    if len(tokens) >= 3 and tokens[0] == "go" and tokens[1] == "run" and tokens[2].endswith("/cmd/loza"):
        return tokens[3:]
    return None


def _clean_syntax_token(tok: str) -> str:
    """Strip surrounding usage-syntax brackets like `[--force]` -> `--force`."""
    return tok.strip("[]()")


def _is_placeholder(tok: str) -> bool:
    """Return True if token is a documentation placeholder like `<id>` or `PATH`."""
    if not tok:
        return True
    if (tok.startswith("<") and tok.endswith(">")) or (tok.startswith("[") and tok.endswith("]")):
        return True
    if tok.isupper() and len(tok) >= 2 and tok.isalpha():
        return True
    return False


def _validate_loza_invocation(
    rel: str,
    lineno: int,
    tokens: list[str],
    spec: CLISpec,
    is_usage_block: bool,
    lql_queries: list[tuple[str, int, str]],
) -> list[str]:
    """Validate a single `loza ...` token list against CLISpec."""
    errors: list[str] = []
    if not tokens:
        return errors

    cleaned = [_clean_syntax_token(t) for t in tokens if _clean_syntax_token(t)]
    if not cleaned:
        return errors

    # Built-in flags at root level: `loza --help`, `loza --version`
    if cleaned[0] in ("--help", "-h", "--version", "-v"):
        return errors

    # Consume leading global flags before command name.
    idx = 0
    while idx < len(cleaned) and cleaned[idx].startswith("-"):
        tok = cleaned[idx]
        if tok == "--verbose":
            idx += 1
            continue
        if tok == "--output":
            if idx + 1 < len(cleaned) and not _is_placeholder(cleaned[idx + 1]):
                val = cleaned[idx + 1]
                if val not in spec.output_formats:
                    errors.append(
                        f"{rel}:{lineno}: invalid global --output format {val!r} "
                        f"(expected one of: {', '.join(sorted(spec.output_formats))})"
                    )
            idx += 2
            continue
        if tok.startswith("--output="):
            val = tok.split("=", 1)[1]
            if not _is_placeholder(val) and val not in spec.output_formats:
                errors.append(
                    f"{rel}:{lineno}: invalid global --output format {val!r} "
                    f"(expected one of: {', '.join(sorted(spec.output_formats))})"
                )
            idx += 1
            continue
        errors.append(f"{rel}:{lineno}: unknown global flag {tok!r}")
        idx += 1

    if idx >= len(cleaned):
        return errors

    cmd_name = cleaned[idx]
    if _is_placeholder(cmd_name):
        return errors
    idx += 1

    if cmd_name in spec.builtin_commands:
        return errors

    if cmd_name not in spec.commands:
        errors.append(f"{rel}:{lineno}: unknown command {cmd_name!r}")
        return errors

    cmd_spec = spec.commands[cmd_name]
    active_spec = cmd_spec
    rest = cleaned[idx:]

    # Resolve subcommand(s) when the command defines subcommands.
    # Note: commands like `config` allow flags before the subcommand (`loza config [--validation-mode MODE] print`).
    pos_idx = 0
    while active_spec.subcommands and pos_idx < len(rest):
        tok = rest[pos_idx]
        if tok.startswith("-"):
            # Skip flag (and its value if it takes one); we validate all flags below.
            if "=" in tok or tok in (
                "--verbose",
                "--force",
                "--strict",
                "--print",
                "--raw-sql",
                "--metrics",
                "--cortex",
                "--probe-ingest",
            ):
                pos_idx += 1
            else:
                pos_idx += 2
            continue
        if _is_placeholder(tok):
            # Handle `<docker|compose|k8s|helm>` placeholder with valid alternatives.
            inner = tok.strip("<>[]()")
            if "|" in inner:
                alts = [a for a in inner.split("|") if a]
                if all(a in active_spec.subcommands for a in alts):
                    # Use the first alternative's spec (all alternatives share flags like deploy assets).
                    active_spec = active_spec.subcommands[alts[0]]
                    rest = rest[:pos_idx] + rest[pos_idx + 1 :]
                    break
            break
        if "|" in tok:
            # Handle `print|validate` style in `skills/loza-cli.md` text blocks.
            alts = [a for a in tok.split("|") if a]
            bad = [a for a in alts if a not in active_spec.subcommands]
            if bad:
                errors.append(
                    f"{rel}:{lineno}: unknown subcommand(s) {bad} for 'loza {cmd_name}' "
                    f"(expected one of: {', '.join(sorted(active_spec.subcommands))})"
                )
                return errors
            active_spec = active_spec.subcommands[alts[0]]
            rest = rest[:pos_idx] + rest[pos_idx + 1 :]
            break
        if tok in active_spec.subcommands:
            active_spec = active_spec.subcommands[tok]
            rest = rest[:pos_idx] + rest[pos_idx + 1 :]
            # Continue loop in case of nested subcommands (e.g. `collector config print`, `schema blueprint add`).
            continue
        errors.append(
            f"{rel}:{lineno}: unknown subcommand {tok!r} for 'loza {cmd_name}' "
            f"(expected one of: {', '.join(sorted(active_spec.subcommands))})"
        )
        return errors

    if active_spec.requires_subcommand and active_spec is cmd_spec and not is_usage_block:
        errors.append(
            f"{rel}:{lineno}: 'loza {cmd_name}' requires a subcommand "
            f"(one of: {', '.join(sorted(cmd_spec.subcommands))})"
        )

    # Validate flags in remaining tokens.
    allowed_flags = set(spec.global_flags) | set(cmd_spec.flags) | set(active_spec.flags) | {"--help", "-h"}
    has_raw_sql = False
    query_text: str | None = None

    j = 0
    while j < len(rest):
        tok = rest[j]
        if not tok.startswith("-") or tok == "-":
            j += 1
            continue
        flag_name, has_eq, eq_val = tok.partition("=")
        if flag_name == "--raw-sql":
            has_raw_sql = True
        if flag_name == "-q":
            if has_eq:
                query_text = eq_val
            elif j + 1 < len(rest):
                query_text = rest[j + 1]

        if not active_spec.passthrough and flag_name not in allowed_flags:
            errors.append(
                f"{rel}:{lineno}: unknown flag {flag_name!r} for 'loza {cmd_name}"
                + (f" {active_spec.name}" if active_spec is not cmd_spec else "")
                + f"' (allowed: {', '.join(sorted(allowed_flags))})"
            )
        elif flag_name == "--output":
            val = eq_val if has_eq else (rest[j + 1] if j + 1 < len(rest) else "")
            if (
                val
                and not _is_placeholder(val)
                and not val.startswith("-")
                and cmd_name not in spec.output_path_commands
                and val not in spec.output_formats
            ):
                errors.append(
                    f"{rel}:{lineno}: invalid --output format {val!r} for 'loza {cmd_name}' "
                    f"(expected one of: {', '.join(sorted(spec.output_formats))})"
                )

        # Advance past flag value if space-separated and not a boolean flag.
        if not has_eq and flag_name not in (
            "--verbose",
            "--force",
            "--strict",
            "--print",
            "--raw-sql",
            "--metrics",
            "--cortex",
            "--probe-ingest",
            "--help",
            "-h",
        ):
            j += 2
        else:
            j += 1

    if cmd_name == "query" and not has_raw_sql and query_text and not _is_placeholder(query_text):
        lql_queries.append((rel, lineno, query_text))

    return errors


def check_lql_syntax_builtin(query: str) -> str | None:
    """Zero-dependency LQL pipeline syntax check.

    Returns an error message string if invalid, or None if valid.
    LQL queries must begin with ``FROM <source>`` and separate subsequent
    stages with ``|``.
    """
    stripped = query.strip()
    if not stripped:
        return "empty LQL query"

    # Split on `|` outside string literals.
    stages: list[str] = []
    buf: list[str] = []
    in_quote: str | None = None
    escaped = False
    for ch in stripped:
        if in_quote:
            buf.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == in_quote:
                in_quote = None
            continue
        if ch in ('"', "'"):
            in_quote = ch
            buf.append(ch)
            continue
        if ch == "|":
            stages.append("".join(buf).strip())
            buf = []
            continue
        buf.append(ch)
    if in_quote is not None:
        return f"unterminated string literal in LQL query: {query!r}"
    stages.append("".join(buf).strip())

    if any(not stage for stage in stages):
        return f"empty pipeline stage in LQL query: {query!r}"

    # Stage 0 must be `FROM <source>` with no unpiped trailing stage keyword.
    first = stages[0]
    from_match = re.match(r"^from\s+([A-Za-z_][A-Za-z0-9_.]*)\s*(.*)$", first, re.IGNORECASE)
    if not from_match:
        return f"LQL query must start with 'FROM <source>': {query!r}"
    trailing = from_match.group(2).strip()
    if trailing:
        return (
            f"unexpected trailing clause {trailing!r} after 'FROM {from_match.group(1)}' "
            f"(stages must be separated with '|'): {query!r}"
        )

    # Check subsequent stages do not contain unpiped stage keywords like `... limit 100`
    # outside string literals.
    for stage in stages[1:]:
        stage_no_strings = re.sub(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'', '""', stage)
        head_match = re.match(r"^([A-Za-z_]+)\b(.*)$", stage_no_strings, re.IGNORECASE)
        if not head_match:
            return f"invalid LQL stage {stage!r} in query: {query!r}"
        head = head_match.group(1).lower()
        tail = head_match.group(2)
        if head not in LQL_STAGE_KEYWORDS:
            return f"unknown LQL stage keyword {head!r} in query: {query!r}"
        # In a `where` stage, a trailing `limit N`, `sort ...`, or `summarize ...` without `|`
        # is a classic LQL003 error.
        if head == "where":
            unpiped = re.search(r"\b(limit|sort|summarize|project|extend|top|offset|distinct)\b", tail, re.IGNORECASE)
            if unpiped:
                return (
                    f"unpiped stage keyword {unpiped.group(1)!r} inside WHERE stage "
                    f"(missing '|'): {query!r}"
                )
    return None


def check_lql_with_binary(lql_bin: str, query: str) -> str | None:
    """Validate an LQL query using `lql check <query>`."""
    proc = subprocess.run(
        [lql_bin, "check", query],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        return f"lql check failed for {query!r}: {detail}"
    return None


def check_readme_maturity_table(root: Path, spec: CLISpec) -> list[str]:
    """Validate the CLI Command Maturity table in README.md against CommandMaturity."""
    errors: list[str] = []
    readme_path = root / "README.md"
    if not readme_path.is_file():
        return ["README.md: file not found"]

    text = readme_path.read_text(encoding="utf-8")
    section_match = re.search(r"^##\s+CLI Command Maturity\s*$", text, re.MULTILINE)
    if not section_match:
        return ["README.md: missing '## CLI Command Maturity' section"]

    rest = text[section_match.end() :]
    next_heading = re.search(r"^##\s+", rest, re.MULTILINE)
    section_text = rest[: next_heading.start()] if next_heading else rest

    documented: dict[str, str] = {}
    for line in section_text.splitlines():
        row_match = re.match(r"^\|\s*`([^`]+)`\s*\|\s*([a-z]+)\s*\|", line.strip())
        if row_match:
            documented[row_match.group(1)] = row_match.group(2)

    missing = sorted(set(spec.maturity) - set(documented))
    extra = sorted(set(documented) - set(spec.maturity))
    if missing:
        errors.append(
            f"README.md: CLI Command Maturity table is missing command(s): {', '.join(missing)}"
        )
    if extra:
        errors.append(
            f"README.md: CLI Command Maturity table lists unknown command(s): {', '.join(extra)}"
        )
    for cmd in sorted(set(spec.maturity) & set(documented)):
        if documented[cmd] != spec.maturity[cmd]:
            errors.append(
                f"README.md: maturity for '{cmd}' is '{documented[cmd]}' "
                f"but cli/internal/cli/root.go has '{spec.maturity[cmd]}'"
            )
    return errors


def check_command_coverage_and_global_flags(root: Path, spec: CLISpec) -> list[str]:
    """Verify cli/docs/commands.md and cli/docs/command-reference.md cover all shipped commands."""
    errors: list[str] = []

    # 1. cli/docs/commands.md
    commands_md = root / "cli" / "docs" / "commands.md"
    if commands_md.is_file():
        text = commands_md.read_text(encoding="utf-8")
        listed = set(re.findall(r"`loza\s+([a-z][a-z0-9-]*)\b", text))
        missing = sorted(set(spec.maturity) - listed)
        if missing:
            errors.append(
                f"cli/docs/commands.md: missing shipped command(s): {', '.join(missing)}"
            )

    # 2. cli/docs/command-reference.md
    ref_md = root / "cli" / "docs" / "command-reference.md"
    if ref_md.is_file():
        text = ref_md.read_text(encoding="utf-8")
        headings = set(re.findall(r"^###\s+loza\s+([a-z][a-z0-9-]*)\b", text, re.MULTILINE))
        missing = sorted(set(spec.maturity) - headings)
        if missing:
            errors.append(
                f"cli/docs/command-reference.md: missing command section(s): {', '.join(missing)}"
            )

        # Validate Global Flags table entries against spec.global_flags.
        gf_match = re.search(r"^##\s+Global Flags\s*$", text, re.MULTILINE)
        if gf_match:
            rest = text[gf_match.end() :]
            next_h = re.search(r"^##\s+", rest, re.MULTILINE)
            gf_section = rest[: next_h.start()] if next_h else rest
            for line in gf_section.splitlines():
                row_match = re.match(r"^\|\s*`(--?[a-zA-Z0-9_-]+)`\s*\|", line.strip())
                if row_match:
                    flag_name = row_match.group(1)
                    if flag_name not in spec.global_flags:
                        errors.append(
                            f"cli/docs/command-reference.md: fabricated global flag {flag_name!r} "
                            f"(actual global flags: {', '.join(sorted(spec.global_flags))})"
                        )
    return errors


def check_cli_config_docs(root: Path, spec: CLISpec) -> list[str]:
    """Validate CLI YAML config snippets and LOZA_* env vars in CLI docs."""
    errors: list[str] = []
    for rel in CLI_CONFIG_DOC_FILES:
        path = root / rel
        if not path.is_file():
            continue
        text = path.read_text(encoding="utf-8")

        # Check all LOZA_* environment variables referenced in CLI docs.
        for lineno, line in enumerate(text.splitlines(), 1):
            for env_var in re.findall(r"\b(LOZA_[A-Z0-9_]+)\b", line):
                if env_var not in spec.env_vars:
                    errors.append(
                        f"{rel}:{lineno}: unknown CLI environment variable {env_var!r} "
                        f"(CLI reads: {', '.join(sorted(spec.env_vars))})"
                    )

        # Check YAML fenced blocks for invalid top-level keys (e.g. nested `collector:`).
        for lang, start_line, content in _iter_fenced_blocks(text):
            if lang not in ("yaml", "yml"):
                continue
            for offset, raw_line in enumerate(content.splitlines()):
                if not raw_line.strip() or raw_line.lstrip().startswith("#"):
                    continue
                if raw_line[0].isspace():
                    continue
                key_match = re.match(r"^([a-zA-Z0-9_]+)\s*:", raw_line)
                if key_match:
                    key = key_match.group(1)
                    if key not in spec.config_top_keys:
                        errors.append(
                            f"{rel}:{start_line + offset}: unknown CLI config YAML key {key!r} "
                            f"(valid keys: {', '.join(sorted(spec.config_top_keys))})"
                        )
    return errors


def check_docs(
    root: Path,
    doc_files: tuple[str, ...] = DEFAULT_DOC_FILES,
    lql_bin: str | None = None,
) -> list[str]:
    """Run all CLI documentation drift checks against ``root``."""
    spec = extract_cli_spec(root)
    errors: list[str] = []
    lql_queries: list[tuple[str, int, str]] = []

    for rel in doc_files:
        path = root / rel
        if not path.is_file():
            errors.append(f"{rel}: documentation file not found")
            continue
        text = path.read_text(encoding="utf-8")
        for lang, start_line, content in _iter_fenced_blocks(text):
            if lang == "lql":
                q = content.strip()
                if q:
                    lql_queries.append((rel, start_line, q))
                continue
            if lang not in ("", "bash", "sh", "shell", "console", "text"):
                continue
            is_usage_block = lang == "text"
            for stmt_line, stmt in _join_shell_continuations(content, start_line):
                for seg in _split_shell_segments(stmt):
                    tokens = _extract_loza_tokens(seg)
                    if tokens is None:
                        continue
                    errors.extend(
                        _validate_loza_invocation(
                            rel, stmt_line, tokens, spec, is_usage_block, lql_queries
                        )
                    )

    errors.extend(check_readme_maturity_table(root, spec))
    errors.extend(check_command_coverage_and_global_flags(root, spec))
    errors.extend(check_cli_config_docs(root, spec))

    resolved_lql = lql_bin or os.environ.get("LQL_BIN") or shutil.which("lql")
    for rel, lineno, query in lql_queries:
        builtin_err = check_lql_syntax_builtin(query)
        if builtin_err:
            errors.append(f"{rel}:{lineno}: {builtin_err}")
        elif resolved_lql:
            bin_err = check_lql_with_binary(resolved_lql, query)
            if bin_err:
                errors.append(f"{rel}:{lineno}: {bin_err}")

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=REPO_ROOT,
        help="repository root (default: parent of this script's directory)",
    )
    parser.add_argument(
        "--lql-bin",
        default=None,
        help="optional path to lql binary for `lql check` validation",
    )
    args = parser.parse_args(argv)

    errors = check_docs(args.root, lql_bin=args.lql_bin)
    if errors:
        print("FAIL: CLI docs drift check")
        for error in errors:
            print(f"  - {error}")
        return 1

    print("OK: CLI documentation matches Go source and LQL syntax")
    return 0


if __name__ == "__main__":
    sys.exit(main())
