"""Who is asking. Supabase signs the logins, or a local issuer does on the owner's machine."""

import os
import tempfile
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from functools import cache
from ipaddress import IPv6Address, ip_address
from pathlib import Path
from typing import Annotated, Any
from urllib.parse import urlsplit

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from pipelinedoco.adapters import warehouse

ALGORITHM = "ES256"
AUDIENCE = "authenticated"
LOCAL_ISSUER = "pipelinedoco-local"
LOCAL_LIFETIME = timedelta(hours=12)


def is_loopback(address: str) -> bool:
    try:
        ip = ip_address(address)
    except ValueError:
        return False
    if isinstance(ip, IPv6Address) and ip.ipv4_mapped:
        ip = ip.ipv4_mapped
    return ip.is_loopback


def _names_this_machine(host: str) -> bool:
    name = urlsplit(f"//{host.strip()}").hostname or ""
    return name == "localhost" or is_loopback(name)


def is_local(request: Request) -> bool:
    """Whether the local issuer may be used: only on this machine, and never beside Supabase."""
    if os.environ.get("SUPABASE_URL"):
        return False
    # Both ends of the connection. Uvicorn puts the real visitor of a local proxy in `client`.
    ends = request.scope.get("server"), request.scope.get("client")
    if not all(end and is_loopback(end[0]) for end in ends):
        return False
    # A website could point its own name at 127.0.0.1, and then read our answers.
    hosts = [request.headers.get("host", "")]
    for forwarded in request.headers.getlist("x-forwarded-host"):
        hosts += forwarded.split(",")
    try:
        return all(map(_names_this_machine, hosts))
    except ValueError:
        return False


@cache
def _read_key(path: Path) -> ec.EllipticCurvePrivateKey:
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        pem = ec.generate_private_key(ec.SECP256R1()).private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        # Only a complete file gets the name, and the first process wins. The mode is 0600.
        with tempfile.NamedTemporaryFile(dir=path.parent) as file:
            file.write(pem)
            file.flush()
            with suppress(FileExistsError):
                os.link(file.name, path)
    key = serialization.load_pem_private_key(path.read_bytes(), None)
    if not isinstance(key, ec.EllipticCurvePrivateKey):
        raise ValueError(f"{path.name} is not an ES256 key, delete it")
    return key


def local_key() -> ec.EllipticCurvePrivateKey:
    return _read_key(warehouse.doco_home().absolute() / "dev-issuer.pem")


def local_claims(user: str) -> dict[str, Any]:
    now = datetime.now(UTC)
    return {
        "sub": user,
        "iss": LOCAL_ISSUER,
        "aud": AUDIENCE,
        "iat": now,
        "exp": now + LOCAL_LIFETIME,
    }


def local_token(user: str) -> str:
    return jwt.encode(local_claims(user), local_key(), ALGORITHM)


@cache
def _supabase_keys(issuer: str) -> jwt.PyJWKClient:
    return jwt.PyJWKClient(f"{issuer}/.well-known/jwks.json", timeout=5)


def user(
    request: Request,
    login: Annotated[HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))],
) -> str:
    """The ID of the user who signed in. 401 for everyone else."""
    refused = HTTPException(401, "Sign in first", {"WWW-Authenticate": "Bearer"})
    if login is None:
        raise refused
    token = login.credentials
    try:
        key: Any
        if url := os.environ.get("SUPABASE_URL"):
            issuer = f"{url.rstrip('/')}/auth/v1"
            key = _supabase_keys(issuer).get_signing_key_from_jwt(token)
        elif is_local(request):
            issuer, key = LOCAL_ISSUER, local_key().public_key()
        else:
            raise refused
        claims = jwt.decode(
            token,
            key,
            algorithms=[ALGORITHM],
            audience=AUDIENCE,
            issuer=issuer,
            options={"require": ["exp", "iss", "aud", "sub"]},
        )
    except jwt.PyJWKClientConnectionError:
        raise HTTPException(503, "The login service does not answer") from None
    except jwt.PyJWTError:
        raise refused from None
    if not claims["sub"]:
        raise refused
    return str(claims["sub"])


User = Annotated[str, Depends(user)]
