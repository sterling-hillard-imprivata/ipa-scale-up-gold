"""Shared by the converter and the exporter: output that holds real patient data must stay outside this repository."""
import os

# The folder is one level inside the repository.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def is_inside_repo(path: str) -> bool:
    """True when `path` is the repository root or anywhere under it (symlinks resolved)."""
    resolved = os.path.realpath(path)
    root = os.path.realpath(REPO_ROOT)
    return resolved == root or resolved.startswith(root + os.sep)
