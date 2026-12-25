"""Reproduce a hot alert, confirmed stop, priority handover and delayed reply."""
import json
from dataclasses import asdict
from thermal import Device


def replay():
    d = Device()
    events = []

    def record(t, event, **details):
        events.append(dict(t=t, event=event, **details))

    # Only M02 and M08 have fresh observations in this small scenario.
    d.report(96, 2, 1, 38, 0)
    d.enqueue("Q002")
    first = d.dispatch(96)
    record(96, "START", **asdict(first))
    for seq, t in enumerate((106, 116), 2):
        d.report(t, 2, seq, 41, 1)
    record(126, "LOCAL_STOP", temp_c=53)
    mode = d.report(126.25, 2, 4, 53, 1)
    record(126.25, mode, awaiting_stop=d.slots[2].draining)
    d.report(126.3, 8, 1, 34, 0)
    assert d.dispatch(126.4) is None
    accepted = d.stopped(126.6, first)
    record(126.6, "STOP_ACK", accepted=accepted)
    d.enqueue("Q003")
    second = d.dispatch(127)
    record(127, "REDISPATCH", **asdict(second))
    d.report(127.5, 8, 2, 35, 1)
    record(127.5, "START_ACK", handover_s=1.5)
    for seq, t in enumerate(range(137, 238, 10), 3):
        d.report(t, 8, seq, 39, 1)
        if t == 217:
            record(t, "LATE_RESULT", accepted=d.finish(t, first))
    d.report(247, 8, 14, 40, 1)
    record(247.5, "FINISH", accepted=d.finish(247.5, second))
    record(426.25, "STILL_WARM", state=d.report(426.25, 2, 5, 43, 1))
    record(436.25, "RECOVERED", state=d.report(436.25, 2, 6, 42, 1))
    return {"clock": "synthetic_seconds", "events": events,
            "completed": sorted(d.finished), "waiting": list(d.queue),
            "starts": sum(len(s.starts) for s in d.slots)}


if __name__ == "__main__":
    print(json.dumps(replay(), indent=2))
