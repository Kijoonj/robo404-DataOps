"""Simulation owner. Keep CARLA imports outside the offline preview."""

from pathlib import Path

from shared.preview import read_json


def inspect_inputs(root: Path, request_id: str) -> dict:
    request = read_json(root / "requests" / request_id / "replay_request.json")
    return {
        "request_id": request["request_id"],
        "baseline_run_id": request["baseline_run_id"],
        "brake_start_distance_m": request["brake_start_distance_m"],
    }


from contextlib import nullcontext
import hashlib, time
from uuid import uuid4
from shared.core import (
    LIFE,
    RGB,
    TELE,
    uid,
    envelope,
    now,
    v1,
    dump,
    put,
    read,
    validate,
    require,
    lock,
)
from .world import synthetic, carla_world, direction, StopAgent


def run_simulation(
    config: dict,
    output_root: Path,
    *,
    publish=False,
    host="127.0.0.1",
    port=2000,
    timeout=10,
    rate=None,
    run_id=None,
    agent_factory=StopAgent,
):
    run = uid(run_id or str(uuid4()))
    meta = dict(config, run_id=run, started_at_utc=now(), first_frame_id=0)
    validate("metadata", meta)
    s = meta["scenario"]
    require(not rate or rate > 0, "bad_rate")
    dst = output_root / ("published" if publish else "landing") / run
    dst.mkdir(parents=True)
    pub = None
    if publish:
        from .publisher import Publisher

        pub = Publisher(dst / "outbox.sqlite")
    else:
        (dst / "rgb").mkdir()
    count = rgb = 0
    started = False
    times = {}

    def emit(topic, row, img=None):
        if pub:
            pub.add(envelope(topic, run, **row), img)
        else:
            if img is not None:
                (dst / row["object_key"]).write_bytes(img)
            name = "telemetry" if topic == TELE else "sensors"
            with (dst / (name + ".jsonl")).open("a") as file:
                file.write(dump(validate(name, v1(run, **row))) + "\n")

    def end(state, reason):
        if pub:
            pub.add(
                envelope(
                    LIFE,
                    run,
                    state=state,
                    reason=reason,
                    telemetry_count=count,
                    rgb_count=rgb,
                    sensor_event_count=0,
                )
            )

    try:
        agent = agent_factory(meta)
        dx, dy = direction(s)
        ctx = (
            nullcontext(synthetic(meta))
            if meta["source"] == "synthetic"
            else carla_world(meta, host, port, timeout)
        )
        with ctx as frames:
            next(frames)
            command = None
            while True:
                try:
                    obs, images = frames.send(command)
                except StopIteration:
                    break
                if obs:
                    f = obs["frame_id"]
                    if not started:
                        meta["first_frame_id"] = f
                        put(dst / "metadata.json", meta)
                        if pub:
                            pub.add(envelope(LIFE, run, state="started", metadata=meta))
                        started = True
                        x0, y0 = obs["x_m"], obs["y_m"]
                        start = time.monotonic()
                    hz = rate or (
                        1 / s["fixed_delta_seconds"]
                        if publish and meta["source"] == "synthetic"
                        else None
                    )
                    if hz:
                        time.sleep(max(0, start + count / hz - time.monotonic()))
                    command = agent.decide(
                        s["target_distance_m"]
                        - (obs["x_m"] - x0) * dx
                        - (obs["y_m"] - y0) * dy
                    )
                    emit(TELE, {**obs, **command})
                    if count % s["rgb_stride"] == 0:
                        times[f] = obs["simulation_timestamp"]
                    count += 1
                for i, data in images:
                    emit(
                        RGB,
                        dict(
                            frame_id=i,
                            simulation_timestamp=times.pop(i),
                            sensor_id="rgb_front",
                            object_key=f"rgb/{i}.png",
                            size_bytes=len(data),
                            sha256=hashlib.sha256(data).hexdigest(),
                        ),
                        data,
                    )
                    rgb += 1
        require(count == s["frame_count"] and not times, "incomplete")
        if pub:
            pub.drain()
        end("finished", None)
        put(dst / ("_SENT" if publish else "_READY"), "")
        return dst
    except BaseException as ex:
        put(dst / "failure.json", {"reason": repr(ex)})
        if pub and (started or (dst / "metadata.json").exists()):
            end("failed", repr(ex))
        raise
    finally:
        if pub:
            pub.close()


def replay(root, q, out, publish=False, **opts):
    src = root / "requests" / uid(q)
    req = read(src / "replay_request.json", True)
    p = read(src / "proposal.json", True)
    b = uid(req["baseline_run_id"])
    meta = read(root / "raw" / b / "metadata.json", True)
    d = req["brake_start_distance_m"]
    require(
        req["request_id"] == q == p["request_id"]
        and p["baseline_run_id"] == b == meta["run_id"]
        and req["trigger_event_id"] == p["trigger_event_id"]
        and p["new_distance_m"] == d
        and req["agent_version"] == meta["agent_version"]
        and meta["request_id"] is None,
        "link_mismatch",
    )
    mode = "published" if publish else "landing"
    index = out / "replays" / mode / q
    with lock(index / "lock"):
        if (index / "run.json").exists():
            existing = out / mode / uid(read(index / "run.json")["run_id"])
            if (existing / ("_SENT" if publish else "_READY")).exists():
                return existing
            require(not publish, "recovery_required", 4)
        run = str(uuid4())
        put(index / "run.json", {"run_id": run})
        return run_simulation(
            dict(meta, request_id=q, brake_start_distance_m=d),
            out,
            publish=publish,
            run_id=run,
            **opts,
        )


def recover(root, run):
    """Resume persisted sends only. An interrupted physical run cannot synthesize a finish."""
    from .publisher import Publisher

    dst = root / "published" / uid(run)
    require((dst / "outbox.sqlite").is_file(), "missing_outbox", 4)
    with lock(dst / "recovery.lock"):
        pub = Publisher(dst / "outbox.sqlite")
        try:
            row = pub.db.execute("SELECT state FROM terminal WHERE id=1").fetchone()
            require(row and row[0] in ("finished", "failed"), "incomplete", 4)
            put(dst / ("_SENT" if row[0] == "finished" else "_FAILED"), "")
        finally:
            pub.close()
    return dst
