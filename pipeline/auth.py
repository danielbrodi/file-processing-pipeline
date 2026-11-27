import json
import os
import re
from hmac import compare_digest
from typing import Annotated

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

bearer = HTTPBearer(auto_error=False)


def configured_keys() -> dict[str, str]:
    """Load the operator's owner-to-key mapping once at API startup."""
    try:
        keys = json.loads(os.environ.get("PIPELINE_API_KEYS", ""))
    except ValueError:
        raise RuntimeError("Set PIPELINE_API_KEYS to a JSON object mapping owner IDs to API keys") from None
    if not isinstance(keys, dict) or not keys:
        raise RuntimeError("Configure at least one owner and API key")
    for owner, key in keys.items():
        if not owner.strip() or not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", key):
            raise RuntimeError("Each owner needs a nonempty ID and a valid bearer token")
    if len(set(keys.values())) != len(keys) or set(keys).intersection(keys.values()):
        raise RuntimeError("Use distinct API keys and keep owner IDs separate from keys")
    return keys


def authenticated_owner(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
) -> str:
    if credentials and credentials.credentials.isascii():
        for owner, key in request.app.state.api_keys.items():
            if compare_digest(credentials.credentials, key):
                return owner
    raise HTTPException(401, "Valid API key required", headers={"WWW-Authenticate": "Bearer"})


Owner = Annotated[str, Depends(authenticated_owner)]
