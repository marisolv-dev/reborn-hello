#!/usr/bin/env python3
"""Railway browser-calling loop -> reborn remote Chromium (AWS-style CDP gateway).

Mirrors the AWS Sydney nodes' flow (aws_browserless_client.py):
  1. POST {REBORN_CONTROL_URL}/v1/sessions  (Bearer REBORN_CDP_TOKEN)
  2. playwright.chromium.connect_over_cdp(public wss URL on Tailscale Funnel)
  3. browse, then DELETE /v1/sessions/<sid>
"""
from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import deque
from datetime import datetime, timezone
from typing import Any

from flask import Flask, jsonify, request

# ---------------------------------------------------------------------------
# Config (secrets stay in Railway env vars, never in git)
# ---------------------------------------------------------------------------
CONTROL_URL = os.environ.get("REBORN_CONTROL_URL", "https://reborn.tail6b62cc.ts.net").strip().rstrip("/")
WS_BASE = os.environ.get("REBORN_WS_BASE", "wss://reborn.tail6b62cc.ts.net:8443").strip().rstrip("/")
TOKEN = os.environ.get("REBORN_CDP_TOKEN", "").strip()
RUNNER_ID = os.environ.get("RUNNER_ID", "railway-loop").strip()[:40]
COUNTRY = os.environ.get("LOOP_COUNTRY", "us").strip().lower() or "us"
MAX_FRAUD_SCORE = int(os.environ.get("LOOP_MAX_FRAUD_SCORE", "40") or "40")
VERIFY_IPPURE = os.environ.get("LOOP_VERIFY_IPPURE", "1").strip().lower() not in ("0", "false", "no")
LOOP_ENABLED = os.environ.get("LOOP_ENABLED", "1").strip().lower() not in ("0", "false", "no")
LOOP_INTERVAL_S = max(15, int(os.environ.get("LOOP_INTERVAL_S", "300") or "300"))
LOOP_TARGET_URL = os.environ.get("LOOP_TARGET_URL", "https://api.ipify.org?format=json").strip()
LOOP_API_TOKEN = os.environ.get("LOOP_API_TOKEN", "").strip()

app = Flask(__name__)

_cycle_lock = threading.Lock()
_stats_lock = threading.Lock()
_state: dict[str, Any] = {
    "service": "reborn-railway-loop",
    "runner_id": RUNNER_ID,
    "started_at": datetime.now(timezone.utc).isoformat(),
    "last_cycle": None,
    "last_ok_at": None,
    "cycles": 0,
    "ok_cycles": 0,
    "fail_cycles": 0,
    "history": deque(maxlen=30),
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _gw_req(method: str, path: str, payload: dict[str, Any] | None = None, timeout: int = 45) -> dict[str, Any]:
    if not TOKEN:
        raise RuntimeError("reborn_cdp_token_missing")
    headers = {"Accept": "application/json", "Authorization": f"Bearer {TOKEN}"}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(f"{CONTROL_URL}{path}", data=data, headers=headers, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _close_session(session_id: str) -> None:
    if not session_id:
        return
    try:
        _gw_req("DELETE", f"/v1/sessions/{urllib.parse.quote(session_id, safe='')}", timeout=10)
    except Exception:
        pass


def _public_ws_url(gateway_ws_url: str) -> str:
    """Gateway returns ws://100.89.139.11:18997/v1/cdp/<sid>?token=... ; rewrite to public Funnel."""
    sp = urllib.parse.urlsplit(str(gateway_ws_url or ""))
    if not sp.path.startswith("/v1/cdp/"):
        raise RuntimeError("bad_gateway_ws_url")
    q = f"?{sp.query}" if sp.query else ""
    return f"{WS_BASE}{sp.path}{q}"


def _is_transient_nav_error(exc: Exception) -> bool:
    name = type(exc).__name__
    msg = str(exc or "").lower()
    if name in ("TargetClosedError",):
        return True
    return any(
        tok in msg
        for tok in (
            "err_tunnel_connection_failed",
            "err_proxy_connection_failed",
            "err_connection_closed",
            "err_connection_reset",
            "err_timed_out",
            "err_empty_response",
            "net::err_",
            "target page, context or browser has been closed",
        )
    )


def _record_cycle(result: dict[str, Any]) -> None:
    with _stats_lock:
        _state["cycles"] += 1
        if result.get("ok"):
            _state["ok_cycles"] += 1
            _state["last_ok_at"] = _now()
        else:
            _state["fail_cycles"] += 1
        _state["last_cycle"] = result
        _state["history"].append(result)


def _redact(text: str) -> str:
    s = str(text or "")
    if TOKEN:
        s = s.replace(TOKEN, "<REDACTED>")
    return s[:400].replace("\n", " ")


def run_one_cycle(trigger: str = "manual") -> dict[str, Any]:
    """Open a remote Chromium session on reborn, visit LOOP_TARGET_URL, close session."""
    t0 = time.monotonic()
    if not _cycle_lock.acquire(blocking=False):
        return {"ok": False, "skipped": "busy", "trigger": trigger, "at": _now()}

    sid = ""
    browser = None
    result: dict[str, Any] = {
        "ok": False,
        "trigger": trigger,
        "at": _now(),
        "runner_id": RUNNER_ID,
        "target_url": LOOP_TARGET_URL,
    }
    try:
        from playwright.sync_api import sync_playwright

        res = _gw_req(
            "POST",
            "/v1/sessions",
            {
                "runner_id": RUNNER_ID,
                "country": COUNTRY,
                "max_fraud_score": MAX_FRAUD_SCORE,
                "verify_ippure": VERIFY_IPPURE,
                "sticky": True,
            },
            timeout=60,
        )
        sid = str(res.get("session_id") or "")
        ws_url = _public_ws_url(str(res.get("ws_url") or ""))
        if not sid:
            raise RuntimeError("gateway_no_session_id")

        pinfo = res.get("proxy_info") if isinstance(res.get("proxy_info"), dict) else {}
        result["session_id"] = sid[:8]
        result["source"] = res.get("source")
        result["asset_id"] = res.get("asset_id")
        result["proxy_info"] = {
            "ip": pinfo.get("ip"),
            "countryCode": pinfo.get("countryCode"),
            "city": pinfo.get("city"),
            "region": pinfo.get("region"),
            "isResidential": pinfo.get("isResidential"),
            "fraudScore": pinfo.get("fraudScore"),
            "timezone": pinfo.get("timezone"),
        }

        with sync_playwright() as pw:
            browser = pw.chromium.connect_over_cdp(ws_url, timeout=45000)
            ctx = browser.contexts[0] if getattr(browser, "contexts", None) else browser.new_context()
            page = ctx.pages[0] if getattr(ctx, "pages", None) else ctx.new_page()
            try:
                page.set_default_timeout(25000)
            except Exception:
                pass

            nav_err = None
            for attempt in range(2):
                try:
                    page.goto(LOOP_TARGET_URL, wait_until="domcontentloaded", timeout=40000)
                    page.wait_for_timeout(800)
                    nav_err = None
                    break
                except Exception as exc:
                    nav_err = exc
                    if attempt == 0 and _is_transient_nav_error(exc):
                        page.wait_for_timeout(1200)
                        continue
                    raise

            body = (page.inner_text("body") or "").strip()[:600]
            result["ok"] = True
            result["page"] = {
                "url": str(page.url or "")[:300],
                "title": (page.title() or "")[:200],
                "body_excerpt": body,
            }
            result["exit_ip"] = str(pinfo.get("ip") or "")
            result["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
            _ = nav_err
    except Exception as exc:
        result["ok"] = False
        result["error"] = _redact(f"{type(exc).__name__}: {exc}")
        result["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
    finally:
        try:
            if browser is not None:
                browser.close()
        except Exception:
            pass
        if sid:
            _close_session(sid)
        try:
            _cycle_lock.release()
        except RuntimeError:
            pass

    _record_cycle(result)
    return result


def _loop_worker() -> None:
    time.sleep(5)
    while True:
        if LOOP_ENABLED:
            try:
                r = run_one_cycle(trigger="loop")
                print(
                    json.dumps(
                        {
                            "loop": True,
                            "ok": r.get("ok"),
                            "ip": r.get("proxy_info", {}).get("ip") if isinstance(r.get("proxy_info"), dict) else r.get("exit_ip"),
                            "fs": r.get("proxy_info", {}).get("fraudScore") if isinstance(r.get("proxy_info"), dict) else None,
                            "ms": r.get("elapsed_ms"),
                            "err": r.get("error"),
                        },
                        ensure_ascii=False,
                    ),
                    flush=True,
                )
            except Exception as exc:
                print(f"loop_worker_error {type(exc).__name__}: {_redact(exc)}", flush=True)
        time.sleep(LOOP_INTERVAL_S)


_worker_started = False
_worker_guard = threading.Lock()


def _ensure_worker() -> None:
    global _worker_started
    with _worker_guard:
        if _worker_started or not LOOP_ENABLED:
            return
        t = threading.Thread(target=_loop_worker, name="reborn-browser-loop", daemon=True)
        t.start()
        _worker_started = True


def _public_status() -> dict[str, Any]:
    with _stats_lock:
        hist = list(_state["history"])
        out = {
            "ok": True,
            "service": _state["service"],
            "runner_id": RUNNER_ID,
            "started_at": _state["started_at"],
            "loop_enabled": LOOP_ENABLED,
            "loop_interval_s": LOOP_INTERVAL_S,
            "target_url": LOOP_TARGET_URL,
            "gateway_configured": bool(CONTROL_URL and WS_BASE and TOKEN),
            "control_url": CONTROL_URL,
            "ws_base": WS_BASE,
            "cycles": _state["cycles"],
            "ok_cycles": _state["ok_cycles"],
            "fail_cycles": _state["fail_cycles"],
            "last_ok_at": _state["last_ok_at"],
            "last_cycle": _state["last_cycle"],
            "history": hist[-10:],
        }
    return out


@app.get("/")
def home():
    _ensure_worker()
    st = _public_status()
    return jsonify(
        {
            "ok": True,
            "service": "reborn-railway-loop",
            "loop_enabled": st["loop_enabled"],
            "loop_interval_s": st["loop_interval_s"],
            "cycles": st["cycles"],
            "last_cycle_ok": (st["last_cycle"] or {}).get("ok") if isinstance(st["last_cycle"], dict) else None,
        }
    )


@app.get("/healthz")
def healthz():
    _ensure_worker()
    return jsonify({"ok": True, "service": "reborn-railway-loop", "gateway_configured": bool(TOKEN)})


@app.get("/status")
def status():
    _ensure_worker()
    return jsonify(_public_status())


@app.get("/gateway/health")
def gateway_health():
    _ensure_worker()
    try:
        return jsonify(_gw_req("GET", "/v1/health", timeout=20))
    except Exception as exc:
        return jsonify({"ok": False, "error": _redact(f"{type(exc).__name__}: {exc}")}), 502


@app.post("/loop")
def loop_once():
    _ensure_worker()
    if LOOP_API_TOKEN:
        auth = request.headers.get("Authorization", "")
        if auth != f"Bearer {LOOP_API_TOKEN}":
            return jsonify({"ok": False, "error": "unauthorized"}), 401
    res = run_one_cycle(trigger="http")
    code = 200 if res.get("ok") or res.get("skipped") == "busy" else 502
    return jsonify(res), code


_ensure_worker()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
