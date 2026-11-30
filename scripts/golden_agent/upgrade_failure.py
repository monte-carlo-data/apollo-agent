#!/usr/bin/env python3
"""Decide what a golden-agent job does after `montecarlo agents upgrade` failed (YET-3751).

    <failed upgrade output> | upgrade_failure.py

Reads the CLI's output on stdin, prints one decision as its last stdout line and always
exits 0; the job reads that line:

- `retry`: `Update failed: 404 ...` or `429 ...`, matched on the HTTP code because the
  wording varies. Cloud Run can't resolve the freshly pushed tag through mirror.gcr.io
  yet, or is rate limited. Asking again later works, so the job retries until its deadline.
- `import_failed`: `Update failed: 400 Container import failed`. Cloud Run resolved the
  tag, created a revision and could not import the image. Asking again with the same
  image creates no new revision and returns the same error, so the job fails at once.
  Preceded by lines that say so, the first one with the marker `golden-agent-import-failed`.
- `fail`: anything else (a timeout, a rejected downgrade, an unknown error).

Stdlib only.
"""

from __future__ import annotations

import re
import sys

RETRY = "retry"
IMPORT_FAILED = "import_failed"
FAIL = "fail"
MARKER = "golden-agent-import-failed"

_IMPORT_FAILED = "Update failed: 400 Container import failed"
_RETRYABLE = re.compile(r"Update failed: (404|429) ")

_EXPLANATION = f"""\
{MARKER}: Cloud Run could not import the new image (400 Container import failed).
Likely cause: Cloud Run pulls Docker Hub images through Google's mirror.gcr.io, which
throttles its reads from Docker Hub while it fetches a freshly pushed tag. The image itself
is normally fine (YET-3751).
Rerunning this job cannot help: it sends the same image again, Cloud Run creates no new
revision and reports the same error.
A new build is needed, because a new image tag gets a new revision: push another commit to
dev, or put the PR back in the merge queue.
The agent keeps running its previous version."""


def classify(output: str) -> str:
    if _IMPORT_FAILED in output:
        return IMPORT_FAILED
    if _RETRYABLE.search(output):
        return RETRY
    return FAIL


def main(argv: list[str] | None = None) -> int:
    decision = classify(sys.stdin.read())
    if decision == IMPORT_FAILED:
        print(_EXPLANATION)
    print(decision)
    return 0


if __name__ == "__main__":
    sys.exit(main())
