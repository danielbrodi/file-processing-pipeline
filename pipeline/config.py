import json
import os


def webhook_endpoints():
    """Keep the exact operator strings for admission and dispatch membership checks."""
    # The file worker also reads settings here but has no HTTP client.
    import httpx

    try:
        endpoints = json.loads(os.environ.get("PIPELINE_WEBHOOK_ENDPOINTS", "[]"))
        if not isinstance(endpoints, list):
            raise ValueError
        for endpoint in endpoints:
            if (not isinstance(endpoint, str) or not endpoint.isascii() or not endpoint.isprintable()
                    or any(char in endpoint for char in " #\\")):
                raise ValueError
            url = httpx.URL(endpoint)
            if (url.scheme not in {"http", "https"} or not url.host or url.userinfo
                    or str(url) != endpoint or (url.port is not None and not 1 <= url.port <= 65535)):
                raise ValueError
    except (ValueError, httpx.InvalidURL):
        raise ValueError("PIPELINE_WEBHOOK_ENDPOINTS requires a JSON array of canonical HTTP(S) endpoints") from None
    return frozenset(endpoints)


def positive_setting(name, default):
    raw = os.environ.get(name, str(default))
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} must be a positive integer") from None
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value
