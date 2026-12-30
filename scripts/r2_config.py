"""Cloudflare R2 settings shared by the DuckDB runners."""

import os

ENDPOINT = os.environ.get("R2_ENDPOINT", "")
ACCESS_KEY_ID = os.environ.get("R2_ACCESS_KEY_ID", "")
SECRET_ACCESS_KEY = os.environ.get("R2_SECRET_ACCESS_KEY", "")
BUCKET = os.environ.get("R2_BUCKET", "")


def validate():
    if not all((ENDPOINT, ACCESS_KEY_ID, SECRET_ACCESS_KEY, BUCKET)):
        raise ValueError("Set R2_ENDPOINT, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY and R2_BUCKET")


def check_cli(parser):
    try:
        validate()
    except ValueError as exc:
        parser.error(str(exc))
