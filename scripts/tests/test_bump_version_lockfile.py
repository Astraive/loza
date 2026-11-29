import shutil
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


def test_bump_updates_only_loza_lockfile_package(tmp_path):
    script = tmp_path / "scripts" / "bump-version.sh"
    script.parent.mkdir()
    shutil.copy2(ROOT / "scripts" / "bump-version.sh", script)

    lockfile = tmp_path / "sdks" / "rs" / "Cargo.lock"
    lockfile.parent.mkdir(parents=True)
    lockfile.write_text(
        '[[package]]\nname = "hybrid-array"\nversion = "0.4.1"\n\n'
        '[[package]]\nname = "lock_api"\nversion = "0.4.1"\n\n'
        '[[package]]\nname = "loza"\nversion = "0.4.1"\n\n'
        '[[package]]\nname = "regex-automata"\nversion = "0.4.1"\n'
    )
    # The release script always runs codegen after the bump; isolate that
    # unrelated step in this minimal temporary repository.
    generator = tmp_path / "spec" / "codegen" / "generate.py"
    generator.parent.mkdir(parents=True)
    generator.write_text("")

    subprocess.run(
        ["bash", str(script), "0.4.2", "0.4.1"],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    )

    assert lockfile.read_text() == (
        '[[package]]\nname = "hybrid-array"\nversion = "0.4.1"\n\n'
        '[[package]]\nname = "lock_api"\nversion = "0.4.1"\n\n'
        '[[package]]\nname = "loza"\nversion = "0.4.2"\n\n'
        '[[package]]\nname = "regex-automata"\nversion = "0.4.1"\n'
    )
