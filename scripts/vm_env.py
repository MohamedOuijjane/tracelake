"""Generate a private .env once, before starting Compose on a fresh VM."""

import base64
import os
import secrets
from pathlib import Path


def generate(template: str) -> str:
    lines = []
    for line in template.splitlines():
        key, _, _ = line.partition("=")
        if key == "AIRFLOW_FERNET_KEY":
            token = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")
            line = f"{key}={token}"
        elif key.endswith("_PASSWORD") or key == "AIRFLOW_SECRET_KEY":
            line = f"{key}={secrets.token_hex(24)}"
        lines.append(line)
    return "\n".join(lines) + "\n"


def main() -> None:
    content = generate(Path(".env.example").read_text(encoding="utf-8"))
    os.umask(0o077)
    try:
        with Path(".env").open("x", encoding="utf-8") as target:
            target.write(content)
    except FileExistsError:
        print("Existing .env preserved. Check its credentials before first startup.")
    else:
        print("Created a private .env. Keep it with the VM and its volumes.")


if __name__ == "__main__":
    main()
