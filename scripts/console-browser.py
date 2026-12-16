#!/usr/bin/env python3
"""Drive the console in Firefox, Chrome, or Safari and save a screenshot.

Requires a WebDriver already listening at DIAVASI_WEBDRIVER (default
http://127.0.0.1:4444) and a console at DIAVASI_URL.
"""
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request

BASE = os.environ.get("DIAVASI_URL", "http://127.0.0.1:7799")
TOKEN = os.environ.get("DIAVASI_API_TOKEN", "demo-token")
DRIVER = os.environ.get("DIAVASI_WEBDRIVER", "http://127.0.0.1:4444")
BROWSER = os.environ.get("DIAVASI_BROWSER", "safari")
SHOT = os.environ.get(
    "DIAVASI_SCREENSHOT", "docs/screenshots/console-overview.png"
)


def call(method, path, body=None, session=None):
    url = DRIVER + path
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as err:
        detail = err.read().decode("utf-8", "replace")
        raise SystemExit(f"{method} {path} -> {err.code} {detail}") from err
    if not raw:
        return {}
    return json.loads(raw)


def capabilities():
    always = {"browserName": BROWSER}
    if BROWSER == "firefox":
        always["moz:firefoxOptions"] = {"args": ["-headless"]}
    elif BROWSER == "chrome":
        always["goog:chromeOptions"] = {
            "args": [
                "--headless=new",
                "--no-sandbox",
                "--disable-dev-shm-usage",
                "--disable-gpu",
            ]
        }
    return {"capabilities": {"alwaysMatch": always}}


def main():
    created = call("POST", "/session", capabilities())
    sid = created["value"]["sessionId"]
    prefix = f"/session/{sid}"
    try:
        call("POST", prefix + "/url", {"url": BASE + "/console"})
        script = """
          const input = document.getElementById('token');
          input.value = arguments[0];
          document.getElementById('token-form').requestSubmit();
          return document.getElementById('console-errors').textContent;
        """
        call(
            "POST",
            prefix + "/execute/sync",
            {"script": script, "args": [TOKEN]},
        )
        errors = ""
        text = ""
        deadline = time.time() + 10
        while time.time() < deadline:
            errors = call(
                "POST",
                prefix + "/execute/sync",
                {
                    "script": "return document.getElementById('console-errors').textContent",
                    "args": [],
                },
            )["value"]
            text = call(
                "POST",
                prefix + "/execute/sync",
                {"script": "return document.body.innerText", "args": []},
            )["value"]
            if errors.strip() or "orders" in text:
                break
            time.sleep(0.4)
        if errors.strip():
            print(errors, file=sys.stderr)
            return 1
        if "orders" not in text:
            print(text[:500], file=sys.stderr)
            return 1
        png = call("GET", prefix + "/screenshot")["value"]
        os.makedirs(os.path.dirname(SHOT) or ".", exist_ok=True)
        with open(SHOT, "wb") as out:
            out.write(base64.b64decode(png))
        print(f"wrote {SHOT}")
        return 0
    finally:
        call("DELETE", prefix)


if __name__ == "__main__":
    sys.exit(main())
