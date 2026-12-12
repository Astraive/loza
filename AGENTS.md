# Agent & Contributor Guidelines

## Local Documentation Checks

When adding or editing Markdown documentation or docs tooling, run these checks locally before opening a pull request:

```bash
# Run markdown link validation and kebab-case filename checks
bash scripts/lint-docs.sh

# Run unit tests for the docs lint scripts
python3 -m unittest tools/test_check_doc_links.py

# Check documentation version claims and historical banners
python3 scripts/check_docs_versions.py
```

### Markdown Filename Convention

- All new `.md` files must use `kebab-case` (lowercase letters, digits, and hyphens, e.g. `my-new-doc.md`).
- Standard top-level files (`AGENTS.md`, `CHANGELOG.md`, `README.md`, `RELEASE.md`, `LICENSE`, `LICENSE.md`) are exempt.
- Existing pre-existing non-kebab-case paths are tracked in the frozen allowlist at `tools/kebab-case-legacy-allowlist.txt`.
  - Do **not** add new paths to `tools/kebab-case-legacy-allowlist.txt`.
  - If you rename or remove an allowlisted file, remove its entry from `tools/kebab-case-legacy-allowlist.txt` (stale entries fail CI).
