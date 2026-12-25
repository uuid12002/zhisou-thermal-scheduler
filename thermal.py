"""Single-writer, in-memory thermal guard for one logical device.

Times are monotonic seconds from a caller's clock. No hardware or network I/O.
A device adapter must stop unsafe work locally, even if this process is down.
"""
from collections import deque
from dataclasses import dataclass, field
from math import isfinite

CAP = 8
WINDOW = 3600
DURATION = 120
COOL = 300
ROTATE = 5
TRIP = 52.0
RESUME = 42.0
RISE = 6.0
HEARTBEAT = 10
WIDTH = 10
ACTIVE = 8


def timing(detection_ms, confirmed_ms=350, matched_ms=400, ack_ms=500):
    stages = (detection_ms, confirmed_ms, matched_ms, ack_ms)
    if any(type(x) is not int or x < 0 for x in stages):
        raise ValueError("invalid duration")
    return {"end_to_end_ms": sum(stages), "after_alert_ms": sum(stages[1:]),
            "within_target": sum(stages) <= 3000}


def prune(starts, now):
    """The physical start ledger uses (now - 3600, now]."""
    while starts and starts[0] <= now - WINDOW:
        starts.popleft()


@dataclass(frozen=True)
class Lease:
    job: str
    generation: int
    slot: int
    epoch: int


@dataclass
class Slot:
    seq: int = 0
    last_seen: float = float("-inf")
    temp: float = float("inf")
    mode: str = "UNKNOWN"
    until: float = 0
    completed: int = 0
    starts: deque = field(default_factory=deque)
    current: Lease | None = None
    draining: bool = False


class Device:
    """All mutations run serially on a single owner. Stop ACKs must be trusted."""
    def __init__(self, epoch=1):
        self.epoch = epoch
        self.slots = [Slot() for _ in range(WIDTH)]
        self.queue = deque()
        self.retry = deque()
        self.generation = {}
        self.finished = set()
        self.time = 0

    def _at(self, now):
        if not isfinite(now) or now < self.time:
            raise ValueError("clock moved backwards or is non-finite")
        self.time = now

    def _slot(self, idx):
        if type(idx) is not int or not 0 <= idx < WIDTH:
            raise ValueError("unknown slot")
        return self.slots[idx]

    @staticmethod
    def _stop(s, mode, now):
        if s.mode != "BROKEN":
            s.mode = mode
        if mode == "HOT":
            s.until = max(s.until, now + COOL)
            s.completed = 0
        if s.current is not None:
            s.draining = True

    def report(self, now, idx, seq, temp, starts, health="ok", epoch=1):
        """Apply one fresh observation. Never reissue work from a report alone."""
        self.expire(now)
        s = self._slot(idx)
        if epoch != self.epoch or type(seq) is not int or seq <= s.seq:
            return "STALE"
        s.seq, s.last_seen = seq, now
        prune(s.starts, now)
        if s.mode == "BROKEN" or health == "broken":
            self._stop(s, "BROKEN", now)
        elif health == "hot":
            self._stop(s, "HOT", now)
        elif type(temp) not in (float, int) or not isfinite(temp) or temp < -40:
            self._stop(s, "SENSOR", now)
        elif temp >= TRIP:
            self._stop(s, "HOT", now)
        elif health != "ok" or type(starts) is not int or starts != len(s.starts):
            self._stop(s, "RECONCILE", now)
        elif s.draining:
            return "STOP_PENDING"
        else:
            s.temp = temp
            if s.until and (now < s.until or temp > RESUME):
                s.mode = "COOLING"
            else:
                s.mode, s.until = "READY", 0
        return s.mode

    def expire(self, now):
        """Return newly detected timeouts. No silence is treated as a stop ACK."""
        self._at(now)
        expired = []
        for idx, s in enumerate(self.slots):
            if s.mode not in ("UNKNOWN", "OFFLINE", "BROKEN") and now - s.last_seen > HEARTBEAT:
                self._stop(s, "OFFLINE", now)
                expired.append(idx)
        return expired

    def enqueue(self, job):
        if not isinstance(job, str) or not job.strip():
            raise ValueError("invalid job id")
        if job in self.generation:
            return False
        self.generation[job] = 1
        self.queue.append(job)
        return True

    def dispatch(self, now):
        self.expire(now)
        if not (self.retry or self.queue):
            return None
        if sum(s.current is not None for s in self.slots) >= ACTIVE:
            return None
        old = self.retry[0][1] if self.retry else None
        candidates = []
        for idx, s in enumerate(self.slots):
            prune(s.starts, now)
            if idx == old or s.current or s.mode != "READY" or s.draining:
                continue
            if len(s.starts) >= CAP or s.temp + RISE >= TRIP:
                continue
            # On a retry, prefer a healthy spare before a regular slot.
            rank = (idx < ACTIVE if old is not None else idx >= ACTIVE)
            candidates.append((rank, len(s.starts), s.temp, idx))
        if not candidates:
            return None
        idx = min(candidates)[-1]
        s = self.slots[idx]
        job = self.retry.popleft()[0] if self.retry else self.queue.popleft()
        lease = Lease(job, self.generation[job], idx, self.epoch)
        s.starts.append(now)
        s.current = lease
        return lease

    def stopped(self, now, lease):
        """Call only after the adapter has positively confirmed local stop/fencing."""
        self._at(now)
        s = self._slot(lease.slot)
        if s.current != lease or not s.draining:
            return False
        s.current, s.draining = None, False
        self.generation[lease.job] += 1
        self.retry.append((lease.job, lease.slot))
        return True

    def finish(self, now, lease):
        self.expire(now)
        s = self._slot(lease.slot)
        if s.current != lease or s.draining:
            return False
        self.finished.add(lease.job)
        s.current = None
        s.completed += 1
        if s.completed >= ROTATE:
            s.mode, s.until, s.completed = "COOLING", now + COOL, 0
        else:
            # Reacquire temperature after the completed attempt.
            s.mode = "UNKNOWN"
        return True
