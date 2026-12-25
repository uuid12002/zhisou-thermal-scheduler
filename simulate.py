"""离线离散事件模型。运行 python simulate.py 即可输出 JSON 报告。"""
from collections import deque
from dataclasses import dataclass, field
import heapq
import json
from thermal import (ACTIVE, CAP, COOL, DURATION, HEARTBEAT, RESUME, RISE,
                     ROTATE, TRIP, WIDTH, prune, timing)
from math import exp

DAY = 86400


@dataclass
class Module:
    slot: int
    starts: deque = field(default_factory=deque)
    total: int = 0
    busy: bool = False
    broken: bool = False
    cool_until: float = 0
    last_stop: float = 0
    temp: float = 32
    streak: int = 0
    tau: int = 600

    def temperature(self, now):
        idle = max(0, now - self.last_stop)
        return 32 + (self.temp - 32) * exp(-idle / self.tau)

    def eligible(self, now):
        prune(self.starts, now)
        if self.busy or self.broken or len(self.starts) >= CAP:
            return False
        if now < self.cool_until:
            return False
        current = self.temperature(now)
        if self.cool_until and current > RESUME:
            return False
        self.cool_until = 0
        return current + RISE < TRIP


def simulate_device(device, hourly=72, failure=None, fixed=False, tau=600, snapshots=None, detection_ms=250):
    """每台设备有自己的任务队列和十个独立的物理计数器。"""
    delay = timing(detection_ms)['end_to_end_ms'] / 1000
    slots = [Module(i, tau=tau) for i in range(WIDTH)]
    active = set(range(ACTIVE))
    # 偏移打散设备出发时刻，最后一批留足执行时间。
    events = []
    if failure not in (None, 'broken', 'hot') or not 1 <= hourly <= 3600 or tau <= 0:
        raise ValueError('invalid simulation parameters')
    for hour in range(24):
        for seq in range(hourly):
            due = hour * 3600 + device % 60 + seq * 3456 // hourly
            job = hour * hourly + seq
            heapq.heappush(events, (due, 3, job, -1, 0))
    ready, priority = deque(), deque()
    attempts, finished = {}, set()
    max_queue = max_window = peak_busy = rotations = 0
    trips = breaches = late = 0
    max_wait = 0
    peak_temp = 32
    trace, switches = [], []
    wake = None
    running = 0
    pending_stop = 0
    while events:
        now, event, job, idx, generation = heapq.heappop(events)
        if now > DAY:
            break
        if event == 0:  # 正常完成
            if attempts[job] != generation:
                late += 1
                continue
            m = slots[idx]
            assert m.busy and job not in finished
            m.busy = False
            running -= 1
            m.last_stop = now
            peak_temp = max(peak_temp, m.temp)
            breaches += int(m.temp >= TRIP)
            finished.add(job)
            m.streak += 1
            if m.streak == ROTATE:
                m.streak = 0
                m.cool_until = now + COOL
                rotations += 1
                if not fixed:
                    active.discard(idx)
                    candidates = [s for s in slots
                                  if s.slot not in active and s.eligible(now)]
                    if candidates:
                        active.add(min(candidates, key=lambda s: s.total).slot)
        elif event == 1:  # 设备本地检测，立即中止并撤销旧代次
            m = slots[idx]
            m.busy = False
            running -= 1
            m.last_stop = now
            m.broken = failure == "broken"
            if not m.broken:
                m.temp = TRIP + 1
                m.cool_until = now + COOL
                m.streak = 0
                trips += 1
                peak_temp = max(peak_temp, m.temp)
            active.discard(idx)
            attempts[job] += 1  # 本地停机、旧执行权失效后才允许补位
            # 模拟上报、隔离确认、匹配、接单的总预算，非实测。
            pending_stop += 1
            heapq.heappush(events, (now + delay, 2, job, idx, generation))
        elif event == 2:
            pending_stop -= 1
            priority.append((job, now - delay, idx))
        elif event == 3:
            ready.append((job, now, -1))
        else:
            wake = None
        while (priority or ready) and running < ACTIVE:
            retry = bool(priority)
            candidates = [s for s in slots if (not fixed or s.slot < ACTIVE)
                          and s.eligible(now)]
            if not candidates:
                break
            # 轮换时允许同机候补接管，身份切换不清除物理用量。
            m = min(candidates, key=lambda s: (s.total, s.slot in active
                                              if retry else s.slot not in active, s.slot))
            if m.slot not in active:
                if len(active) >= ACTIVE:
                    free = [s for s in slots if s.slot in active and not s.busy]
                    active.remove(max(free, key=lambda s: s.total).slot)
                active.add(m.slot)
            j, due, old = (priority if retry else ready).popleft()
            assert now >= m.cool_until and len(m.starts) < CAP
            assert all(s.slot in active for s in slots if s.busy)
            m.temp = m.temperature(now) + RISE
            m.starts.append(now)
            m.total += 1
            m.busy = True
            running += 1
            g = attempts.setdefault(j, 1)
            max_window = max(max_window, len(m.starts))
            max_wait = max(max_wait, now - due)
            peak_busy = max(peak_busy, running)
            if retry:
                assert m.slot != old
                switches.append(dict(job=j, old=old, new=m.slot, delay_s=now-due))
            if device == 0 and (j < 12 or j == 48 or retry):
                trace.append([j, now, m.slot, g, len(m.starts)])
            heapq.heappush(events, (now + DURATION, 0, j, m.slot, g))
            if failure and j == 2 and g == 1:
                heapq.heappush(events, (now + 30, 1, j, m.slot, g))
        if snapshots is not None and now < 3600:
            # Save the current physical state, without running eligibility checks.
            status = []
            for s in slots:
                if s.broken:
                    label = "损坏隔离"
                elif s.busy:
                    label = "执行中"
                elif s.cool_until and (now < s.cool_until or s.temperature(now) > RESUME):
                    label = "冷却中"
                elif s.slot in active:
                    label = "主用空闲"
                else:
                    label = "候补"
                status.append([label, s.total])
            snapshots.append(dict(t=now, jobs=len(finished), running=running,
                                  waiting=len(ready)+len(priority), modules=status,
                                  event=["完成回执","故障中止","优先补位","任务到达","复查队列"][event],
                                  job=job))
        max_queue = max(max_queue, len(ready) + len(priority))
        if (ready or priority) and wake is None:
            wake = now + HEARTBEAT
            heapq.heappush(events, (wake, 4, -1, -1, 0))
    assert running <= ACTIVE and max_window <= CAP
    assert len(finished) + len(ready) + len(priority) + running + pending_stop == hourly * 24
    return dict(device=device, accepted=hourly*24, finished=len(finished),
                starts=sum(s.total for s in slots), queued=len(ready)+len(priority),
                running=running, pending_stop=pending_stop, max_queue=max_queue, peak_concurrency=peak_busy,
                peak_hourly=max_window, rotations=rotations,
                peak_model_c=round(peak_temp, 2), injected_hot=trips,
                normal_end_overtemp=breaches, stale_callbacks=late,
                max_wait_s=max_wait, switches=switches,
                slot_starts=[s.total for s in slots], trace=trace)


def run():
    fleet = [simulate_device(i) for i in range(200)]
    baseline = {k:sum(d[k] for d in fleet) for k in
                ("accepted","finished","starts","queued","running","rotations",
                 "normal_end_overtemp")}
    for k in ("max_queue","peak_hourly","peak_model_c","max_wait_s"):
        baseline[k] = max(d[k] for d in fleet)
    assert baseline["accepted"] == 345600
    assert baseline["normal_end_overtemp"] == 0
    report = dict(baseline=baseline, device0=fleet[0],
                  failed=simulate_device(0, failure="broken"),
                  hot=simulate_device(0, failure="hot"),
                  silent=simulate_device(0, failure='broken', detection_ms=9900),
                  slow_cooling=simulate_device(0, tau=1200),
                  fixed_reserve=simulate_device(0, fixed=True),
                  overload=simulate_device(0, hourly=90))
    for case in ("failed", "hot"):
        assert report[case]['finished'] == 1728
        assert report[case]["stale_callbacks"] == 1
        assert report[case]["switches"][0]["delay_s"] <= 3
    assert baseline['finished'] == 345600 and baseline['max_queue'] == 0
    assert report['slow_cooling']['queued'] > 0 and report['overload']['queued'] > 0
    assert report['silent']['switches'][0]['delay_s'] > 3
    return report


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2))
