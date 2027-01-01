"""Open the browser only once the server actually answers.

The launcher starts this helper in a minimized window next to the server,
so the user never lands on "page unavailable" while the store is still
being opened and integrity-checked.
"""

from __future__ import annotations

import sys
import time
import urllib.request
import webbrowser

probe = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:5010/api/healthz"
target = sys.argv[2] if len(sys.argv) > 2 else "http://localhost:5010"
deadline = time.time() + 1800  # 30 minutes is plenty even for a huge first check

while time.time() < deadline:
    try:
        with urllib.request.urlopen(probe, timeout=2) as response:
            if response.status < 500:
                webbrowser.open(target)
                sys.exit(0)
    except Exception:
        pass
    time.sleep(1)

sys.exit(1)
