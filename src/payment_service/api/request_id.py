"""Safe request-correlation identifiers for logs and response headers."""

from uuid import uuid4


def normalize_request_id(value: object) -> str:
    """Keep bounded visible ASCII IDs and replace every unsafe shape."""

    if isinstance(value, str) and 0 < len(value) <= 128:
        try:
            encoded = value.encode("ascii")
        except UnicodeEncodeError:
            pass
        else:
            if all(0x21 <= byte <= 0x7E for byte in encoded):
                return value
    return str(uuid4())


__all__ = ["normalize_request_id"]
