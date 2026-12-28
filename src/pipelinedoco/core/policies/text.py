"""Hides secrets in text before it is stored, logged or shown to a model."""

import os
import re

SECRET_NAME = re.compile("KEY|TOKEN|SECRET|PASSWORD", re.IGNORECASE)
MIN_SECRET_LENGTH = 8  # shorter values would also hide ordinary words
URL_CREDENTIALS = re.compile(r"://[^/\s]+@")  # up to the last @, a password can contain one


def mask(text: str) -> str:
    """The text without values of secret environment variables and credentials in URLs."""
    secrets = {
        value
        for name, value in os.environ.items()
        if SECRET_NAME.search(name) and len(value) >= MIN_SECRET_LENGTH
    }
    # Longest first, so a secret that contains another one leaves no rest.
    for secret in sorted(secrets, key=len, reverse=True):
        text = text.replace(secret, "***")
    return URL_CREDENTIALS.sub("://***@", text)
