#!/usr/bin/env python3
"""Unit tests for the workflow security enforcement check."""

from __future__ import annotations

import re
import importlib.util

import unittest
from pathlib import Path

_SCRIPTS_DIR = Path(__file__).resolve().parent
_SPEC = importlib.util.spec_from_file_location(
    "check_workflow_security", _SCRIPTS_DIR / "check-workflow-security.py"
)
assert _SPEC is not None and _SPEC.loader is not None
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)
check_directory = _MODULE.check_directory
check_file = _MODULE.check_file
USES_RE = _MODULE.USES_RE
PINNED_ACTION_RE = _MODULE.PINNED_ACTION_RE

SHA = "a" * 40
INDEPENDENT_USES_RE = re.compile(r"^\s*(?:-\s*)?uses:\s*([^\s#]+)")


def external_action_refs(lines: list[str]) -> list[tuple[int, str]]:
    refs = []
    for lineno, line in enumerate(lines, 1):
        match = INDEPENDENT_USES_RE.match(line)
        if match is None:
            continue
        ref = match.group(1)
        if not ref.startswith("./"):
            refs.append((lineno, ref))
    return refs



class CheckWorkflowSecurityTests(unittest.TestCase):
    def test_inventory_covers_named_steps_and_reusable_jobs(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            f"      - name: checkout\n"
            f"        uses: actions/checkout@{SHA}\n"
            "  reuse:\n"
            f"    uses: actions/reusable-workflow@{SHA}\n"
        )
        lines = workflow.splitlines()
        refs = external_action_refs(lines)
        self.assertEqual(
            [ref for _, ref in refs],
            [f"actions/checkout@{SHA}", f"actions/reusable-workflow@{SHA}"],
        )
        self.assertEqual(
            external_action_refs(["uses: ./.github/workflows/local.yml"]), []
        )
        for lineno, ref in refs:
            mutated = lines.copy()
            mutated[lineno - 1] = mutated[lineno - 1].replace(
                ref, f"{ref.split('@', 1)[0]}@not-a-sha", 1
            )
            findings = check_file("\n".join(mutated), "inventory.yml")
            self.assertTrue(
                any(
                    f"inventory.yml:{lineno}: action must" in finding
                    for finding in findings
                ),
                f"checker missed {ref!r}",
            )

    def test_unpinned_action_is_rejected(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    runs-on: ubuntu-latest\n"
            "    steps:\n"
            "      - uses: actions/checkout@v4\n"
        )
        findings = check_file(workflow, "test.yml")
        self.assertTrue(any("40-character-sha" in f for f in findings), findings)

    def test_moving_ref_is_rejected(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - uses: dtolnay/rust-toolchain@stable\n"
        )
        self.assertTrue(any("40-character-sha" in f for f in check_file(workflow)))

    def test_bare_sha_is_rejected(self) -> None:
        # A bare SHA is not a resolvable GitHub Actions reference: the
        # owner/repo prefix must be present too.
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            f"      - uses: {SHA} # v4\n"
        )
        findings = check_file(workflow, "bare.yml")
        self.assertTrue(any("40-character-sha" in f for f in findings), findings)
        self.assertTrue(any(SHA in f for f in findings), findings)

    def test_pinned_action_with_subpath_is_accepted(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            f"      - uses: github/codeql-action/upload-sarif@{SHA} # v4\n"
        )
        self.assertEqual(check_file(workflow), [])

    def test_pinned_action_is_accepted(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            f"      - uses: actions/checkout@{SHA} # v4\n"
        )
        self.assertEqual(check_file(workflow), [])

    def test_local_reusable_workflow_is_exempt(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  call:\n"
            "    uses: ./.github/workflows/publish.yml\n"
        )
        self.assertEqual(check_file(workflow), [])

    def test_top_level_write_is_rejected(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: write\n"
            "  id-token: write\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
        )
        findings = check_file(workflow, "release.yml")
        self.assertTrue(any("contents: write" in f for f in findings), findings)
        self.assertTrue(any("id-token: write" in f for f in findings), findings)

    def test_top_level_write_all_is_rejected(self) -> None:
        findings = check_file("permissions: write-all\njobs:\n")
        self.assertTrue(any("write-all" in f for f in findings), findings)

    def test_job_level_write_is_allowed(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  publish:\n"
            "    permissions:\n"
            "      contents: write\n"
            "      id-token: write\n"
            "    steps:\n"
        )
        self.assertEqual(check_file(workflow), [])

    def test_missing_top_level_permissions_is_rejected(self) -> None:
        findings = check_file("jobs:\n  build:\n    steps:\n")
        self.assertTrue(any("missing top-level" in f for f in findings), findings)

    def test_unverified_curl_unzip_is_rejected(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - name: Install tool\n"
            "        run: |\n"
            "          curl -fsSL https://example.com/tool.zip -o /tmp/tool.zip\n"
            "          unzip -o /tmp/tool.zip -d /tmp/tool\n"
        )
        findings = check_file(workflow, "unverified.yml")
        self.assertTrue(any("SHA-256 verification" in f for f in findings), findings)

    def test_unverified_curl_sudo_unzip_is_rejected(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - name: Install protoc\n"
            "        run: |\n"
            "          curl -fsSL https://example.com/protoc.zip -o /tmp/protoc.zip\n"
            "          sudo unzip -o /tmp/protoc.zip -d /usr/local bin/protoc\n"
        )
        findings = check_file(workflow, "protoc.yml")
        self.assertTrue(any("SHA-256 verification" in f for f in findings), findings)

    def test_unverified_wget_tar_is_rejected(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - run: |\n"
            "          wget -q https://example.com/tool.tar.gz -O /tmp/tool.tar.gz\n"
            "          tar -xzf /tmp/tool.tar.gz -C /tmp\n"
        )
        findings = check_file(workflow, "wget.yml")
        self.assertTrue(any("SHA-256 verification" in f for f in findings), findings)

    def test_single_line_unverified_curl_pipe_tar_is_rejected(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - run: curl -fsSL https://example.com/tool.tar.gz | tar -xz\n"
        )
        findings = check_file(workflow, "pipe.yml")
        self.assertTrue(any("SHA-256 verification" in f for f in findings), findings)

    def test_checksum_after_extraction_is_rejected(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - name: Install tool\n"
            "        run: |\n"
            "          curl -fsSL https://example.com/tool.zip -o /tmp/tool.zip\n"
            "          unzip -o /tmp/tool.zip -d /tmp/tool\n"
            "          echo 'deadbeef  /tmp/tool.zip' | sha256sum -c -\n"
        )
        findings = check_file(workflow, "order.yml")
        self.assertTrue(any("SHA-256 verification" in f for f in findings), findings)

    def test_commented_checksum_does_not_bypass_check(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - name: Install tool\n"
            "        run: |\n"
            "          curl -fsSL https://example.com/tool.zip -o /tmp/tool.zip\n"
            "          # echo 'deadbeef  /tmp/tool.zip' | sha256sum -c -\n"
            "          unzip -o /tmp/tool.zip -d /tmp/tool\n"
        )
        findings = check_file(workflow, "comment.yml")
        self.assertTrue(any("SHA-256 verification" in f for f in findings), findings)

    def test_verified_curl_sha256sum_unzip_is_accepted(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - name: Install protoc\n"
            "        run: |\n"
            "          curl -fsSL https://example.com/protoc.zip -o /tmp/protoc.zip\n"
            "          echo 'deadbeef  /tmp/protoc.zip' | sha256sum -c -\n"
            "          sudo unzip -o /tmp/protoc.zip -d /usr/local bin/protoc\n"
        )
        self.assertEqual(check_file(workflow, "verified.yml"), [])

    def test_verified_curl_shasum_tar_is_accepted(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  build:\n"
            "    steps:\n"
            "      - name: Install tool\n"
            "        run: |\n"
            "          curl -fsSL https://example.com/tool.tar.gz -o /tmp/tool.tar.gz\n"
            "          echo 'deadbeef  /tmp/tool.tar.gz' | shasum -a 256 -c -\n"
            "          tar -xzf /tmp/tool.tar.gz -C /tmp\n"
        )
        self.assertEqual(check_file(workflow, "shasum.yml"), [])

    def test_real_workflows_pass(self) -> None:
        directory = Path(__file__).resolve().parent.parent / ".github" / "workflows"
        findings = check_directory(directory)
        self.assertEqual(findings, [], "\n".join(findings))

        # Independently inventory action references; a checker parser regression
        # must not silently skip one while this workflow check still passes.
        for path in sorted(directory.glob("*.y*ml")):
            lines = path.read_text(encoding="utf-8").splitlines()
            for lineno, ref in external_action_refs(lines):
                self.assertIsNotNone(
                    PINNED_ACTION_RE.fullmatch(ref),
                    f"{path.name}:{lineno}: invalid action reference {ref!r}",
                )

                # Prove the checker actually visits this independently found ref.
                mutated_lines = lines.copy()
                action = ref.split("@", 1)[0]
                mutated_lines[lineno - 1] = lines[lineno - 1].replace(
                    ref, f"{action}@not-a-sha", 1
                )
                mutated_findings = check_file(
                    "\n".join(mutated_lines), path.name
                )
                self.assertTrue(
                    any(
                        f"{path.name}:{lineno}: action must" in finding
                        for finding in mutated_findings
                    ),
                    f"{path.name}:{lineno}: checker missed {ref!r}",
                )

    def test_write_job_without_dry_run_guard_is_rejected(self) -> None:
        workflow = (
            "on:\n"
            "  workflow_call:\n"
            "    inputs:\n"
            "      dry_run:\n"
            "        type: boolean\n"
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  publish:\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      contents: write\n"
            "    steps:\n"
            f"      - uses: actions/checkout@{SHA}\n"
        )
        findings = check_file(workflow, "release.yml")
        self.assertTrue(
            any("must be guarded by 'inputs.dry_run != true'" in f for f in findings),
            findings,
        )

    def test_verify_job_with_write_permissions_is_rejected(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  verify:\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      contents: write\n"
            "    steps:\n"
            f"      - uses: actions/checkout@{SHA}\n"
        )
        findings = check_file(workflow, "verify.yml")
        self.assertTrue(
            any("verification job 'verify' must not request write permissions" in f for f in findings),
            findings,
        )

    def test_write_job_with_dependency_install_or_tests_is_rejected(self) -> None:
        workflow = (
            "on:\n"
            "  workflow_call:\n"
            "    inputs:\n"
            "      dry_run:\n"
            "        type: boolean\n"
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  publish:\n"
            "    if: inputs.dry_run != true\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      contents: write\n"
            "    steps:\n"
            "      - run: python -m pip install pyyaml\n"
            "      - name: Run tests\n"
            "        run: |\n"
            "          go test ./...\n"
        )
        findings = check_file(workflow, "mixed.yml")
        self.assertTrue(any("pip install" in f for f in findings), findings)
        self.assertTrue(any("go test" in f for f in findings), findings)

    def test_write_job_with_docker_build_push_action_is_rejected(self) -> None:
        workflow = (
            "on:\n"
            "  workflow_call:\n"
            "    inputs:\n"
            "      dry_run:\n"
            "        type: boolean\n"
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  publish:\n"
            "    if: inputs.dry_run != true\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      packages: write\n"
            "    steps:\n"
            "      - name: Build and push image\n"
            f"        uses: docker/build-push-action@{SHA}\n"
        )
        findings = check_file(workflow, "docker-write.yml")
        self.assertTrue(
            any(
                "write-privileged job 'publish' runs 'docker/build-push-action'" in f
                for f in findings
            ),
            findings,
        )

    def test_read_only_verify_job_with_docker_build_push_action_is_accepted(self) -> None:
        workflow = (
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  verify:\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      contents: read\n"
            "    steps:\n"
            "      - name: Build image locally\n"
            f"        uses: docker/build-push-action@{SHA}\n"
        )
        self.assertEqual(check_file(workflow, "docker-verify.yml"), [])

    def test_job_level_secret_env_is_rejected(self) -> None:
        workflow = (
            "on:\n"
            "  workflow_call:\n"
            "    inputs:\n"
            "      dry_run:\n"
            "        type: boolean\n"
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  publish:\n"
            "    if: inputs.dry_run != true\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      contents: write\n"
            "    env:\n"
            "      DOCKERHUB_TOKEN: ${{ secrets.DOCKERHUB_TOKEN }}\n"
            "    steps:\n"
            f"      - uses: actions/checkout@{SHA}\n"
        )
        findings = check_file(workflow, "secret-env.yml")
        self.assertTrue(
            any("binds secret in job-level env 'DOCKERHUB_TOKEN'" in f for f in findings),
            findings,
        )

    def test_unguarded_docker_login_is_rejected(self) -> None:
        workflow = (
            "on:\n"
            "  workflow_call:\n"
            "    inputs:\n"
            "      dry_run:\n"
            "        type: boolean\n"
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  verify:\n"
            "    runs-on: ubuntu-latest\n"
            "    steps:\n"
            "      - name: Login to GHCR\n"
            f"        uses: docker/login-action@{SHA}\n"
        )
        findings = check_file(workflow, "ghcr.yml")
        self.assertTrue(
            any("docker/login-action" in f and "inputs.dry_run != true" in f for f in findings),
            findings,
        )

    def test_unguarded_caller_secret_forwarding_is_rejected(self) -> None:
        workflow = (
            "on:\n"
            "  workflow_dispatch:\n"
            "    inputs:\n"
            "      dry_run:\n"
            "        type: boolean\n"
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  publish-js:\n"
            "    uses: ./.github/workflows/npm-publish.yml\n"
            "    secrets:\n"
            "      NPM_TOKEN: ${{ secrets.NPM_TOKEN }}\n"
        )
        findings = check_file(workflow, "caller.yml")
        self.assertTrue(
            any("forwards secrets without an 'inputs.dry_run != true' guard" in f for f in findings),
            findings,
        )

    def test_valid_split_workflow_is_accepted(self) -> None:
        workflow = (
            "on:\n"
            "  workflow_call:\n"
            "    inputs:\n"
            "      dry_run:\n"
            "        type: boolean\n"
            "        default: false\n"
            "permissions:\n"
            "  contents: read\n"
            "jobs:\n"
            "  verify:\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      contents: read\n"
            "    steps:\n"
            f"      - uses: actions/checkout@{SHA}\n"
            "      - run: python -m pip install pyyaml\n"
            "      - run: go test ./...\n"
            "  publish:\n"
            "    needs: verify\n"
            "    if: inputs.dry_run != true\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      contents: write\n"
            "      packages: write\n"
            "    steps:\n"
            f"      - uses: actions/checkout@{SHA}\n"
            "      - name: Login to GHCR\n"
            f"        uses: docker/login-action@{SHA}\n"
            "        with:\n"
            "          registry: ghcr.io\n"
            "          username: ${{ github.actor }}\n"
            "          password: ${{ github.token }}\n"
        )
        self.assertEqual(check_file(workflow, "split.yml"), [])

    def test_release_workflow_mutations_fail_security_check(self) -> None:
        workflows_dir = Path(__file__).resolve().parent.parent / ".github" / "workflows"
        docker_wf = (workflows_dir / "publish-docker.yml").read_text(encoding="utf-8")

        # 1. Adding write permission to verify job must fail.
        mutated_verify = docker_wf.replace(
            "  verify:\n"
            "    if: inputs.component == 'collector' || inputs.component == 'cortex'\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      contents: read",
            "  verify:\n"
            "    if: inputs.component == 'collector' || inputs.component == 'cortex'\n"
            "    runs-on: ubuntu-latest\n"
            "    permissions:\n"
            "      contents: write",
            1,
        )
        self.assertNotEqual(mutated_verify, docker_wf)
        self.assertTrue(check_file(mutated_verify, "publish-docker.yml"))

        # 2. Exposing a secret in job-level env must fail.
        mutated_env = docker_wf.replace(
            "  publish:\n"
            "    needs: verify\n"
            "    if: inputs.dry_run != true\n",
            "  publish:\n"
            "    needs: verify\n"
            "    if: inputs.dry_run != true\n"
            "    env:\n"
            "      DOCKERHUB_TOKEN: ${{ secrets.DOCKERHUB_TOKEN }}\n",
            1,
        )
        self.assertNotEqual(mutated_env, docker_wf)
        self.assertTrue(
            any(
                "job-level env" in f
                for f in check_file(mutated_env, "publish-docker.yml")
            )
        )

        # 3. Removing the dry_run gate from publish (guarding Login to GHCR) must fail.
        mutated_login = docker_wf.replace("    if: inputs.dry_run != true\n", "", 1)
        self.assertNotEqual(mutated_login, docker_wf)
        findings = check_file(mutated_login, "publish-docker.yml")
        self.assertTrue(any("docker/login-action" in f for f in findings), findings)

    def test_publish_docker_gates_trivy_in_verify_and_isolates_sarif_upload(self) -> None:
        workflows_dir = Path(__file__).resolve().parent.parent / ".github" / "workflows"
        docker_wf = (workflows_dir / "publish-docker.yml").read_text(encoding="utf-8")
        jobs = {job.job_id: job for job in _MODULE._parse_jobs(docker_wf.splitlines())}

        self.assertEqual(list(jobs), ["verify", "publish", "upload-sarif"])

        verify = jobs["verify"]
        self.assertEqual(verify.write_permissions, [])
        verify_uses = [step.uses or "" for step in verify.steps]
        self.assertTrue(
            any(ref.startswith("aquasecurity/trivy-action@") for ref in verify_uses),
            verify_uses,
        )
        self.assertTrue(
            any(ref.startswith("actions/upload-artifact@") for ref in verify_uses),
            verify_uses,
        )

        publish = jobs["publish"]
        publish_write_scopes = {scope for _, scope, _ in publish.write_permissions}
        self.assertNotIn("security-events", publish_write_scopes)
        self.assertIn("attestations", publish_write_scopes)
        publish_uses = [step.uses or "" for step in publish.steps]
        self.assertFalse(
            any(ref.startswith("docker/build-push-action@") for ref in publish_uses),
            publish_uses,
        )
        self.assertTrue(
            any(ref.startswith("actions/download-artifact@") for ref in publish_uses),
            publish_uses,
        )
        self.assertTrue(
            any(
                ref.startswith("actions/attest-build-provenance@")
                for ref in publish_uses
            ),
            publish_uses,
        )
        self.assertFalse(
            any(ref.startswith("aquasecurity/trivy-action@") for ref in publish_uses),
            publish_uses,
        )
        self.assertFalse(
            any(
                ref.startswith("github/codeql-action/upload-sarif@")
                for ref in publish_uses
            ),
            publish_uses,
        )

        # Re-introducing docker/build-push-action into publish must fail Rule 4.
        mutated_build = docker_wf.replace(
            "      - name: Download verified image archive\n",
            f"      - name: Build image\n        uses: docker/build-push-action@{SHA}\n"
            "      - name: Download verified image archive\n",
            1,
        )
        self.assertNotEqual(mutated_build, docker_wf)
        build_findings = check_file(mutated_build, "publish-docker.yml")
        self.assertTrue(
            any(
                "write-privileged job 'publish' runs 'docker/build-push-action'" in f
                for f in build_findings
            ),
            build_findings,
        )

        upload_sarif = jobs["upload-sarif"]
        self.assertTrue(
            _MODULE._is_dry_run_guarded(upload_sarif.if_expr),
            upload_sarif.if_expr,
        )
        upload_write_scopes = {scope for _, scope, _ in upload_sarif.write_permissions}
        self.assertEqual(upload_write_scopes, {"security-events"})
        upload_uses = [step.uses or "" for step in upload_sarif.steps]
        self.assertTrue(
            any(ref.startswith("actions/download-artifact@") for ref in upload_uses),
            upload_uses,
        )
        self.assertTrue(
            any(
                ref.startswith("github/codeql-action/upload-sarif@")
                for ref in upload_uses
            ),
            upload_uses,
        )

        # Removing the dry_run gate from upload-sarif must fail Rule 4.
        mutated_upload = docker_wf.replace(
            "    if: ${{ always() && inputs.dry_run != true && needs.verify.result != 'skipped' }}\n",
            "    if: ${{ always() && needs.verify.result != 'skipped' }}\n",
            1,
        )
        self.assertNotEqual(mutated_upload, docker_wf)
        findings = check_file(mutated_upload, "publish-docker.yml")
        self.assertTrue(
            any(
                "write-privileged job 'upload-sarif'" in f
                and "inputs.dry_run != true" in f
                for f in findings
            ),
            findings,
        )


if __name__ == "__main__":
    unittest.main()
