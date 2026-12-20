"""Fail unless the sdist and the wheel in a directory contain exactly the allowed files.

Usage: python scripts/check_dist.py dist
"""

from __future__ import annotations

import re
import sys
import tarfile
import zipfile
from pathlib import Path

WHEEL_ALLOWED = [
    r"mailfetch/[a-z_]+\.py",
    r"mailfetch/py\.typed",
    r"mailfetch-[^/]+\.dist-info/(METADATA|WHEEL|RECORD|licenses/LICENSE)",
]
WHEEL_REQUIRED = ["mailfetch/__init__.py", "mailfetch/_core.py", "mailfetch/py.typed"]

SDIST_ALLOWED = [
    r"src/mailfetch/[a-z_]+\.py",
    r"src/mailfetch/py\.typed",
    r"tests/(conftest|clients|fake_api|test_(?!live)[a-z_]+)\.py",
    r"tests/(openapi|webhook_vector)\.json",
    r"(README|CHANGELOG)\.md",
    r"LICENSE",
    r"pyproject\.toml",
    r"PKG-INFO",
    r"\.gitignore",  # hatchling always adds it to an sdist
]
SDIST_REQUIRED = ["src/mailfetch/__init__.py", "README.md", "LICENSE", "pyproject.toml", "tests/conftest.py"]


def check(names: list[str], allowed: list[str], required: list[str], label: str) -> list[str]:
    problems = [f"{label}: not allowed: {name}" for name in names if not any(re.fullmatch(p, name) for p in allowed)]
    problems += [f"{label}: missing: {name}" for name in required if name not in names]
    return problems


def main(directory: str) -> int:
    folder = Path(directory)
    wheels, sdists = sorted(folder.glob("mailfetch-*.whl")), sorted(folder.glob("mailfetch-*.tar.gz"))
    if len(wheels) != 1 or len(sdists) != 1:
        print(f"expected one wheel and one sdist in {folder}, found {len(wheels)} and {len(sdists)}")
        return 1
    with zipfile.ZipFile(wheels[0]) as wheel:
        wheel_names = wheel.namelist()
    with tarfile.open(sdists[0]) as sdist:
        members = [m.name for m in sdist.getmembers() if m.isfile()]
    root = members[0].split("/", 1)[0]
    sdist_names = [name.split("/", 1)[1] for name in members if name.startswith(root + "/")]
    problems = check(wheel_names, WHEEL_ALLOWED, WHEEL_REQUIRED, wheels[0].name)
    problems += check(sdist_names, SDIST_ALLOWED, SDIST_REQUIRED, sdists[0].name)
    for line in problems:
        print(line)
    if not problems:
        print(f"{wheels[0].name}: {len(wheel_names)} files, {sdists[0].name}: {len(sdist_names)} files: OK")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "dist"))
