"""Optional phone alerts through a free Telegram bot. Needs two environment variables on Render:
TELEGRAM_BOT_TOKEN (from @BotFather) and TELEGRAM_CHAT_ID. Without them everything else works, nothing is sent.
Messages are sent from a background thread (never blocks the dashboard), identical texts are not repeated within 10 minutes,
and at most 20 messages per hour leave the server."""
import threading
import time

import data

_SENT = {}
_HOUR = []
_LOCK = threading.Lock()
STAT = {"sent": 0, "err": ""}


def enabled():
    return bool(data.key("TELEGRAM_BOT_TOKEN") and data.key("TELEGRAM_CHAT_ID"))


def _post(text):
    try:
        r = data.bounded_get(f"https://api.telegram.org/bot{data.key('TELEGRAM_BOT_TOKEN')}/sendMessage",
                             params={"chat_id": data.key("TELEGRAM_CHAT_ID"), "text": text[:900]}, total=15, read=10)
        ok = r.status_code == 200
        STAT["err"] = "" if ok else f"HTTP {r.status_code}"
        if ok:
            STAT["sent"] += 1
    except Exception as e:
        STAT["err"] = repr(e)[:120]


def send(text):
    """Fire-and-forget. Returns True if the message was queued."""
    if not enabled() or not text:
        return False
    now = time.time()
    with _LOCK:
        if now - _SENT.get(text[:80], 0) < 600:
            return False
        _HOUR[:] = [t for t in _HOUR if now - t < 3600]
        if len(_HOUR) >= 20:
            return False
        _SENT[text[:80]] = now
        _HOUR.append(now)
        if len(_SENT) > 300:
            for k in [k for k, t in _SENT.items() if now - t > 3600]:
                _SENT.pop(k, None)
    threading.Thread(target=_post, args=(text,), daemon=True).start()
    return True
