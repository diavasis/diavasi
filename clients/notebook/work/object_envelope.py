#!/usr/bin/env python3
"""Decode a diavasi.object.v1 envelope and name the worker's next step.

The server delivers a reference. This script does not download the object.
A missing version and checksum is a NACK. Otherwise the worker issues a
conditional GET or a confined open.
"""

import json
import sys


def decide(payload: bytes) -> str:
    envelope = json.loads(payload)
    if envelope.get("schema") != "diavasi.object.v1":
        raise SystemExit("unknown envelope schema")
    retrieval = envelope.get("retrieval") or {}
    kind = retrieval.get("kind")
    if not envelope.get("version") and not envelope.get("checksum"):
        return "nack version_mismatch"
    if kind == "object":
        return "get if_match" if envelope.get("version") else "get"
    if kind == "file":
        return "open confined"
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
        "identity": "docs/a.txt\u0000etag",
        "version": "etag",
        "retrieval": {"kind": "object", "bucket": "diavasi"},
    }
).encode()


if __name__ == "__main__":
    main()
