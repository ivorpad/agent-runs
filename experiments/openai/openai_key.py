"""Shared by the live scripts: require OPENAI_API_KEY in the environment (export it or put it in .env)."""

import os
from pathlib import Path


def load() -> None:
    if os.environ.get("OPENAI_API_KEY"):
        return
    env_file = Path(__file__).resolve().parents[2] / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            key, sep, value = line.partition("=")
            if sep and key.strip() == "OPENAI_API_KEY":
                os.environ["OPENAI_API_KEY"] = value.strip().strip('"')
                return
    raise SystemExit("OPENAI_API_KEY is not set (export it or add it to .env)")
