#!/usr/bin/env python3
"""Decode a diavasi.object.v1 envelope and name the worker's next step.

The server delivers a reference. This script does not download the object.
No version means a plain GET or a confined open. That contract is weaker.
It is not a version_mismatch NACK.
"""

import json
import sys


def decide(payload: bytes) -> str:
    envelope = json.loads(payload)
    if envelope.get("schema") != "diavasi.object.v1":
        raise SystemExit("unknown envelope schema")
    retrieval = envelope.get("retrieval") or {}
    kind = retrieval.get("kind")
    if kind == "object":
        if envelope.get("version"):
            return "get if_match"
        return "get weaker"
    if kind == "file":
        return "open confined weaker" if not envelope.get("version") else "open confined"
    raise SystemExit("unknown retrieval")


def main() -> None:
    if sys.stdin.isatty():
        raw = SAMPLE
    else:
        raw = sys.stdin.buffer.read() or SAMPLE
    print(decide(raw))


SAMPLE = json.dumps(
    {
        "schema": "diavasi.object.v1",
        "source_id": "docs",
        "key": "docs/a.txt",
        "identity": {"key": "docs/a.txt", "version": "etag"},
        "version": "etag",
        "retrieval": {"kind": "object", "bucket": "diavasi"},
    }
).encode()


if __name__ == "__main__":
    main()
