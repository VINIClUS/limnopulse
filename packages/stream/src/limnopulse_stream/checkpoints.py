import shutil
from pathlib import Path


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
        if path.is_dir() and path.name != current_job:
            shutil.rmtree(path, ignore_errors=True)
            removed.append(path)
    return removed


def latest_checkpoint_of(job_dir: Path) -> Path | None:
    completed = [path.parent for path in job_dir.glob("chk-*/_metadata") if path.is_file()]
    return max(completed, key=_number) if completed else None


def _number(path: Path) -> int:
    suffix = path.name.removeprefix("chk-")
    return int(suffix) if suffix.isdigit() else -1
