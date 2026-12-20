"""Every python block of README.md compiles; the quickstart runs in the live tests."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

README = (Path(__file__).parent.parent / "README.md").read_text()
BLOCKS = re.findall(r"```python\n(.*?)```", README, re.S)
QUICKSTART_MARK = "<!-- quickstart"


def quickstart() -> str:
    """The python block right after the quickstart mark."""
    after = README.split(QUICKSTART_MARK, 1)[1]
    return re.search(r"```python\n(.*?)```", after, re.S).group(1)


def test_readme_has_the_blocks() -> None:
    assert len(BLOCKS) >= 7
    assert "sign_up(to)" in quickstart()


@pytest.mark.parametrize("number", range(len(BLOCKS)))
def test_block_compiles(number: int) -> None:
    compile(BLOCKS[number], f"README.md block {number + 1}", "exec")


def test_readme_uses_only_the_example_domain() -> None:
    domains = set(re.findall(r"[\w.+-]@([a-z0-9-]+(?:\.[a-z0-9-]+)+)", README))  # addresses, not decorators
    assert domains <= {"pluh.app", "mailfetch.dev"}, domains
