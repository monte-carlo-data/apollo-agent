"""Shared relative-path validation for REST-passthrough proxy clients.

The Snowflake, Salesforce Data Cloud and Azure Data Factory proxy clients
accept a caller-supplied ``path`` that they append to a connection-owned host
and call with a connection-owned credential. If ``path`` could carry its own
scheme or host, the credential would go to an attacker-controlled destination.
``.``/``..`` segments (plain or percent-encoded) are rejected too, so an
appended path can't climb out of its prefix; ``has_dot_segment`` is the shared
helper for that. ``validate_relative_rest_path`` is the single place these
checks live, so all callers enforce the same rules.
"""

import urllib.parse
from typing import Any


def validate_relative_rest_path(path: Any) -> None:
    """Raise ``ValueError`` unless ``path`` is a plain relative URL path.

    A valid path starts with a single ``/``, carries no scheme or host (so
    the request can't be redirected to a different origin), has no
    embedded ``\\r``/``\\n`` (so it can't smuggle extra header/request lines
    into the outgoing request line), and has no ``.``/``..`` segments, even
    percent-encoded (so it can't climb out of the prefix it's appended to).
    """
    try:
        split = urllib.parse.urlsplit(path) if isinstance(path, str) else None
    except ValueError:
        split = None
    if (
        split is None
        or split.scheme
        or split.netloc
        or not path.startswith("/")
        or path.startswith("//")
        or "\r" in path
        or "\n" in path
        or has_dot_segment(split.path)
    ):
        raise ValueError(
            f"path must be a relative path beginning with '/' (no scheme or "
            f"host, no CR/LF, no dot segments), got: {path!r}"
        )


def has_dot_segment(path: str) -> bool:
    """Whether a URL path has a ``.`` or ``..`` segment, plain or percent-encoded."""
    return any(
        urllib.parse.unquote(segment) in (".", "..") for segment in path.split("/")
    )
