from __future__ import annotations

import sys
import urllib.request


def main() -> int:
    try:
        with urllib.request.urlopen(
            "http://127.0.0.1:8000/health/ready",
            timeout=2,
        ) as response:
            return 0 if response.status == 200 else 1
    except Exception:  # healthcheck must translate every failure into a status code
        return 1


if __name__ == "__main__":
    sys.exit(main())
