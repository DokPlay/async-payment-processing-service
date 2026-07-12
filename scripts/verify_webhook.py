from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

PROJECT_SRC = Path(__file__).resolve().parents[1] / "src"
sys.path.insert(0, str(PROJECT_SRC))

from payment_service.services.webhook_verifier import (  # noqa: E402
    DEFAULT_TOLERANCE_SECONDS,
    verify_webhook,
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Verify a payment webhook HMAC signature")
    parser.add_argument("--timestamp", required=True, help="Value of X-Webhook-Timestamp")
    parser.add_argument("--event-id", required=True, help="Value of X-Webhook-Id")
    parser.add_argument("--signature", required=True, help="Value of X-Webhook-Signature")
    parser.add_argument(
        "--body-file",
        type=Path,
        help="Raw request body; stdin is used when this option is omitted",
    )
    parser.add_argument(
        "--tolerance-seconds",
        type=int,
        default=DEFAULT_TOLERANCE_SECONDS,
        help="Maximum allowed timestamp skew in either direction (default: 300)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    secret = os.environ.get("WEBHOOK_SIGNING_SECRET")
    if not secret:
        print("WEBHOOK_SIGNING_SECRET is not set", file=sys.stderr)
        return 2
    if args.tolerance_seconds < 0:
        print("--tolerance-seconds must be non-negative", file=sys.stderr)
        return 2

    body = args.body_file.read_bytes() if args.body_file else sys.stdin.buffer.read()
    valid, detail = verify_webhook(
        body=body,
        timestamp=args.timestamp,
        event_id=args.event_id,
        signature=args.signature,
        secret=secret,
        tolerance_seconds=args.tolerance_seconds,
    )
    if not valid:
        print(detail, file=sys.stderr)
        return 1

    print(detail)
    return 0


if __name__ == "__main__":
    sys.exit(main())
