import shutil
from pathlib import Path

JOB_DIRECTORY_MEMBERS = frozenset({"shared", "taskowned"})


def latest_checkpoint(root: Path) -> Path | None:
    completed = [path.parent for path in root.glob("*/chk-*/_metadata") if path.is_file()]
    if not completed:
        return None
    return max(completed, key=lambda path: (path.stat().st_mtime_ns, _number(path)))


def prune_other_jobs(root: Path, current_job: str) -> list[Path]:
    current = root / current_job
    if latest_checkpoint_of(current) is None:
        return []
    removed: list[Path] = []
    for path in sorted(root.iterdir()):
        if path.name != current_job and _is_job_directory(path):
            shutil.rmtree(path, ignore_errors=True)
            removed.append(path)
    return removed


def _is_job_directory(path: Path) -> bool:
    if not path.is_dir() or path.is_symlink():
        return False
    try:
        children = list(path.iterdir())
    except OSError:
        return False
    return any(
        child.name in JOB_DIRECTORY_MEMBERS or child.name.startswith("chk-") for child in children
    )


def latest_checkpoint_of(job_dir: Path) -> Path | None:
    completed = [path.parent for path in job_dir.glob("chk-*/_metadata") if path.is_file()]
    return max(completed, key=_number) if completed else None


def _number(path: Path) -> int:
    suffix = path.name.removeprefix("chk-")
    return int(suffix) if suffix.isdigit() else -1
