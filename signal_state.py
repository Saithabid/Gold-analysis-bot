"""Signal stability (hysteresis). The signal does NOT flip on every tick.
It changes only when something real happens: a market/news event, or a strong move sustained for 1.5-3 min."""
import math
import time

ENTER = 0.12   # |score| needed to call BUY / SELL
FADE = 0.06    # |score| below this (sustained) -> back to NEUTRAL
FLIP = 0.25    # |score| needed to flip BUY <-> SELL


class SignalState:
    def __init__(self):
        self.cur = None
        self.since = None
        self.entry = None
        self.pend = None
        self.pend_since = 0.0

    def _persist(self, tgt, secs, now):
        if self.pend != tgt:
            self.pend, self.pend_since = tgt, now
            return False
        return now - self.pend_since >= secs

    def _set(self, tgt, price, now):
        if tgt != self.cur:
            self.cur, self.since = tgt, now
            self.entry = price if tgt in ("BUY", "SELL") else None
        self.pend = None

    def step(self, eff, event, price, now=None, fast=False):
        now = now or time.time()
        k = 0.25 if fast else 1.0   # fast mode (data release / shock): 4x quicker to confirm
        tgt = "BUY" if eff >= ENTER else "SELL" if eff <= -ENTER else "NEUTRAL"
        if self.cur is None:
            self._set(tgt, price, now)
        elif tgt == self.cur:
            self.pend = None
        elif self.cur == "NEUTRAL":
            if event or self._persist(tgt, 90 * k, now):
                self._set(tgt, price, now)
        elif tgt == "NEUTRAL":
            lean = eff if self.cur == "BUY" else -eff     # > 0 = score still points the SAME way as our signal
            if lean < FADE and self._persist("NEUTRAL", 180 * k, now):
                self._set("NEUTRAL", price, now)          # flat OR pointing the other way: let the signal go
            elif lean >= FADE:
                self.pend = None  # still leaning our way: keep holding
        else:  # opposite direction
            if abs(eff) >= FLIP and (event or self._persist(tgt, 180 * k, now)):
                self._set(tgt, price, now)
            elif abs(eff) < FLIP:
                # score points the OTHER way but not strongly enough to flip: do NOT keep holding our old signal forever
                # (old bug: BUY stayed 13 hours, 57$ under water). Let it go to WAIT after the normal 3-min confirmation.
                if self._persist("NEUTRAL", 180 * k, now):
                    self._set("NEUTRAL", price, now)
        return self.cur


def confidence_for(final, eff, raw_dec, raw_conf, cap=90):
    """Confidence / up-chance to display for the (possibly held) signal."""
    if final == "NEUTRAL":
        p_up = 100 / (1 + math.exp(-4.5 * eff))
        return 50.0, p_up
    if raw_dec == final:
        conf = raw_conf
    else:  # holding through noise: derive from current score toward our side
        toward = eff if final == "BUY" else -eff
        conf = 50 + 40 * max(0.0, toward)
    conf = max(50.0, min(float(cap), conf))
    return conf, (conf if final == "BUY" else 100 - conf)
