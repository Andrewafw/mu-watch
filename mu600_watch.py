#!/usr/bin/env python3
"""MU price watcher for a public GitHub repo. ALERT ONLY: never trades, holds no trading key,
no wallet address.

Watches one Hyperliquid perp (MU_COIN secret, e.g. the xyz dex MU market) and, when its
mid is at or below MU_LEVEL (secret) OR any 1m candle low since the previous check
(capped lookback) touched that level:
  1. sends one urgent ntfy phone ping (if NTFY_TOPIC is set), and
  2. POSTs one webhook to MU_WEBHOOK_URL with "Authorization: Bearer MU_WEBHOOK_AUTH"
     and JSON body {"source": "mu600", ...} to wake CEO BOT.

One-shot, no re-arm. The trigger is marked done only after the webhook POST succeeded;
otherwise the next check retries. State lives in state/mu600.json, which the workflow
commits back to the repo so it survives across runs.

Logs never print the coin, the level, secrets, URLs or topics.

Modes:
  --loop            keep checking every --interval seconds for up to --max-minutes
  --once            a single check
  --test-webhook    send one harmless webhook with source "mu600-test"; no state change
Exit code 3 from --loop/--once means "triggered and delivered": the workflow then
commits the done state and disables itself.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

HL_INFO = "https://api.hyperliquid.xyz/info"
NTFY_BASE = "https://ntfy.sh"
CAD = 1.41
HTTP_TIMEOUT = 10
UA = "mu-watch/1.0"
AST = ZoneInfo("America/Halifax")
EXIT_DONE = 3


def log(msg: str) -> None:
    print("%s %s" % (datetime.now(AST).strftime("%Y-%m-%d %H:%M:%S %Z"), msg), flush=True)


def ast_str(ts: float) -> str:
    t = datetime.fromtimestamp(ts, AST)
    h = t.hour % 12 or 12
    return "%s %d, %d:%02d %s %s" % (t.strftime("%b"), t.day, h, t.minute, "AM" if t.hour < 12 else "PM", t.tzname() or "AST")


def env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def post_json(url: str, body: dict, timeout: int = HTTP_TIMEOUT) -> dict:
    req = urllib.request.Request(url, json.dumps(body).encode(), {"Content-Type": "application/json", "User-Agent": UA}, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def fetch_mid(coin: str) -> float:
    dex = coin.split(":", 1)[0] if ":" in coin else ""
    body = {"type": "allMids"}
    if dex:
        body["dex"] = dex
    mids = post_json(HL_INFO, body)
    v = mids.get(coin)
    if v in (None, ""):
        raise RuntimeError("coin missing from allMids")
    px = float(v)
    if px <= 0:
        raise RuntimeError("mid not positive")
    return px


def fetch_low(coin: str, start_ms: int, end_ms: int) -> float | None:
    c = post_json(HL_INFO, {"type": "candleSnapshot", "req": {"coin": coin, "interval": "1m", "startTime": int(start_ms), "endTime": int(end_ms)}})
    lows = []
    for k in c or []:
        try:
            lows.append(float(k["l"]))
        except (KeyError, TypeError, ValueError):
            pass
    return min(lows) if lows else None


def load_state(path: str) -> dict:
    try:
        with open(path) as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return {}


def save_state(path: str, d: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(d, f, indent=2, sort_keys=True)
        f.write("\n")
    os.replace(tmp, path)


def post_ntfy(title: str, body: str, priority: str) -> bool:
    topic = env("NTFY_TOPIC")
    if not topic or any(c in topic for c in "/ \n\r\t"):
        log("ntfy skipped: topic not set")
        return False
    req = urllib.request.Request(NTFY_BASE + "/" + urllib.parse.quote(topic, safe=""), data=body.encode(),
                                 headers={"Title": title, "Priority": priority, "Tags": "rotating_light"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as r:
            r.read()
        log("ntfy sent")
        return True
    except urllib.error.HTTPError as e:
        log("ntfy failed: HTTP %s" % e.code)
    except Exception:
        log("ntfy failed: network error")
    return False


def post_webhook(source: str, text: str, extra: dict | None = None) -> bool:
    url, auth = env("MU_WEBHOOK_URL"), env("MU_WEBHOOK_AUTH")
    if not url or not auth:
        log("webhook skipped: MU_WEBHOOK_URL or MU_WEBHOOK_AUTH not set")
        return False
    if not auth.lower().startswith("bearer "):
        auth = "Bearer " + auth
    payload = {"source": source, "text": text}
    if extra:
        payload.update(extra)
    req = urllib.request.Request(url, json.dumps(payload).encode(),
                                 {"Content-Type": "application/json", "Authorization": auth, "User-Agent": UA}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            r.read()
            log("webhook (%s) delivered: HTTP %s" % (source, r.getcode()))
            return 200 <= r.getcode() < 300
    except urllib.error.HTTPError as e:
        log("webhook (%s) failed: HTTP %s" % (source, e.code))
    except Exception:
        log("webhook (%s) failed: network error" % source)
    return False


class Watcher:
    def __init__(self, args):
        self.args = args
        self.coin = env("MU_COIN") or "xyz:MU"
        try:
            self.level = float(env("MU_LEVEL") or "600")
        except ValueError:
            self.level = None
        self.state = load_state(args.state)
        self.last_check_ms = self.state.get("last_check_ms")
        self.errors = 0

    def configured(self) -> bool:
        if not self.coin or self.level is None or self.level <= 0:
            log("config error: MU_COIN and MU_LEVEL must be set as repository secrets")
            return False
        return True

    def check(self) -> str:
        """Returns 'done', 'triggered', 'quiet', or 'error'."""
        if self.state.get("status") == "done":
            return "done"
        now = time.time()
        now_ms = int(now * 1000)
        cap_ms = int(self.args.max_lookback_min * 60_000)
        if self.last_check_ms:
            start = max(int(self.last_check_ms) - 60_000, now_ms - cap_ms)
        else:
            start = now_ms - cap_ms
        try:
            mid = fetch_mid(self.coin)
            low = fetch_low(self.coin, start, now_ms)
        except Exception as e:
            self.errors += 1
            log("price check failed (%s)" % (e if str(e).startswith("coin") or str(e) == "mid not positive" else type(e).__name__))
            return "error"
        self.errors = 0
        self.last_check_ms = now_ms
        hit_mid = mid <= self.level
        hit_low = low is not None and low <= self.level
        if not (hit_mid or hit_low):
            log("checked: above the level (mid %.2f)" % mid)
            return "quiet"
        why = "mid at or below the level" if hit_mid else "a 1m candle low touched the level"
        log("TRIGGER: %s (mid %.2f)" % (why, mid))
        if self.args.dry_run:
            log("dry run: nothing sent")
            return "triggered"
        return "triggered" if self.deliver(mid, low, why, now) else "error"

    def deliver(self, mid, low, why, now) -> bool:
        if not self.state.get("ntfy_sent"):
            body = ("Watched market is at $%.2f USD (CA$%.2f) as of %s: %s. "
                    "" % (mid, mid * CAD, ast_str(now), why))
            if post_ntfy("MU watch: level hit", body, "urgent"):
                self.state["ntfy_sent"] = True
        text = "MU watch trigger: %s. Mid $%.2f at %s." % (why, mid, ast_str(now))
        ok = post_webhook("mu600", text, {"items": [{"tickers": ["MU"], "price_usd": round(mid, 4),
                                                     "price_cad": round(mid * CAD, 4),
                                                     "reason": why,
                                                     "published_utc": datetime.fromtimestamp(now, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}]})
        if ok:
            self.state.update(status="done", done_at=ast_str(now), trigger_mid=mid, trigger_reason=why)
            save_state(self.args.state, self.state)
            log("marked done")
            return True
        self.state["status"] = "pending_delivery"
        save_state(self.args.state, self.state)
        log("webhook not delivered; will retry on the next check")
        return False

    def persist_progress(self) -> None:
        if self.args.dry_run or self.last_check_ms is None:
            return
        if self.state.get("status") != "done":
            self.state["last_check_ms"] = int(self.last_check_ms)
            save_state(self.args.state, self.state)


def test_webhook() -> int:
    ok = post_webhook("mu600-test", "Harmless test from the MU watch GitHub workflow at %s. No action needed." % ast_str(time.time()))
    return 0 if ok else 1


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    m = p.add_mutually_exclusive_group()
    m.add_argument("--loop", action="store_true")
    m.add_argument("--once", action="store_true")
    m.add_argument("--test-webhook", action="store_true")
    p.add_argument("--state", default="state/mu600.json")
    p.add_argument("--interval", type=float, default=30.0)
    p.add_argument("--max-minutes", type=float, default=340.0)
    p.add_argument("--max-lookback-min", type=float, default=90.0)
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args(argv)

    if a.test_webhook:
        return test_webhook()
    w = Watcher(a)
    if w.state.get("status") == "done":
        log("already done earlier; nothing to watch")
        return EXIT_DONE
    if not w.configured():
        return 1
    deadline = time.time() + (a.max_minutes * 60 if a.loop else 0)
    consecutive_errors = 0
    while True:
        started = time.time()
        r = w.check()
        if r == "triggered" and a.dry_run:
            return 0
        if r == "triggered":
            w.persist_progress()
            return EXIT_DONE
        if r == "done":
            return EXIT_DONE
        consecutive_errors = consecutive_errors + 1 if r == "error" else 0
        if not a.loop:
            w.persist_progress()
            return 1 if r == "error" else 0
        if consecutive_errors >= 20:
            log("too many consecutive price errors; ending this run so the next one starts fresh")
            w.persist_progress()
            return 1
        if time.time() + a.interval > deadline:
            break
        time.sleep(max(1.0, a.interval - (time.time() - started)))
    w.persist_progress()
    log("watch window finished; exiting normally")
    return 0


if __name__ == "__main__":
    sys.exit(main())
