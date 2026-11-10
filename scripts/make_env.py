"""Create .env from .env.example, replacing every change_me with a generated secret.

Never overwrites a .env that already has content.
"""

import base64
import os
import secrets
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PLACEHOLDER = "change_me"


def generate(key: str) -> str:
    if key == "AIRFLOW_FERNET_KEY":
        return base64.urlsafe_b64encode(os.urandom(32)).decode()
    if key.endswith("_ADMIN_PASSWORD"):
        return secrets.token_urlsafe(12)
    return secrets.token_hex(24)


def main() -> int:
    target = ROOT / ".env"
    if target.exists() and target.read_text().strip():
        print(".env already exists, leaving it untouched")
        return 0

    lines = []
    for line in (ROOT / ".env.example").read_text().splitlines():
        key, sep, value = line.partition("=")
        if sep and value == PLACEHOLDER:
            line = f"{key}={generate(key)}"
        lines.append(line)

    target.write_text("\n".join(lines) + "\n")
    target.chmod(0o600)
    print("Created .env with generated secrets")
    return 0


if __name__ == "__main__":
    sys.exit(main())
