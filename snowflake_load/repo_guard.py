"""Shared by the converter, the exporter and the loader: output that holds real patient data must stay outside this
repository, and the names the exporter and the loader must agree on."""
import os
import re

SAMPLE_MARKER = "SAMPLE.txt"                 # written by the exporter's --limit; the loader refuses such a directory
TOPIC_NAME = re.compile(r"[A-Za-z0-9._-]+")  # the topic names allowed in the SQL both sides build

# The folder is one level inside the repository.
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def is_inside_repo(path: str) -> bool:
    """True when `path` is the repository root or anywhere under it (symlinks resolved)."""
    resolved = os.path.realpath(path)
    root = os.path.realpath(REPO_ROOT)
    return resolved == root or resolved.startswith(root + os.sep)
