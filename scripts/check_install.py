"""Run with the Python of a clean environment where only the built wheel is installed.

Usage: python -I scripts/check_install.py plain   (installed without extras)
       python -I scripts/check_install.py async   (installed with the async extra)
"""

from __future__ import annotations

import sys

import mailfetch

kind = sys.argv[1]
assert "site-packages" in mailfetch.__file__, f"not the installed wheel: {mailfetch.__file__}"
mailfetch.MailFetch("dummy-key").close()
if kind == "async":
    mailfetch.AsyncMailFetch("dummy-key")
else:
    try:
        mailfetch.AsyncMailFetch("dummy-key")
    except ImportError as exc:
        assert 'pip install "mailfetch[async]"' in str(exc), exc
    else:
        raise AssertionError("AsyncMailFetch worked without the async extra")
print(f"mailfetch {mailfetch.__version__} ({kind}): OK")
