"""One Spark query fills the queue. One worker thread finalizes the runs in it."""
import json
import os
import signal
import sys
from threading import Event, Thread
import time

from analytics.messages import EVENTS, dumps, parse
from analytics.service import _bytes

from .finalizer import Stages, State, archive_state, finalize
from .ledger import Ledger
from .stage import FlywheelError

RESTART_SECONDS = 5


def log(**fields):
    print(dumps(fields), file=sys.stderr, flush=True)


def observe(root, ledger, run_id):
    """Record what is known before the run ends."""
    state = State(root, run_id)
    known = ledger.run(run_id)
    if known and not known["ended"] and state.value["state"] in ("started", "running") and known["started"]:
        state.save("started" if state.value["updated_at"] is None else "running")
    elif known and known["ended"] and state.value["state"] in ("started", "running"):
        state.save("draining", "archive_pending")
    return state.value["state"]


def stream_test(root):
    """Follow run states from stdin JSONL. Live events alone never create a request."""
    ledger, shown = Ledger(root), {}
    try:
        for number, line in enumerate(sys.stdin, 1):
            if not line.strip():
                continue
            try:
                message = json.loads(line)
                record = message["topic"], message["key"].encode(), dumps(message["value"]).encode()
                runs, rejected = ledger.receive([record])
            except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                runs, rejected = [], 1
            if rejected:
                log(status="rejected", line=number)
            for run_id in runs:
                state = observe(root, ledger, run_id)
                if shown.get(run_id) != state:
                    shown[run_id] = state
                    print(dumps({"run_id": run_id, "state": state}), flush=True)
    finally:
        ledger.close()


def valid(topic, key, value):
    try:
        parse(topic, _bytes(key), _bytes(value))
        return True
    except (ValueError, RecursionError):
        return False


def reduce(frame):
    """Use Spark to keep the newest live and final revision per event and one row per distinct alert.

    Messages that break the contract never compete with valid ones: each is passed through to be recorded.
    Rows are (topic, key, value, partition, offset, next offset of the partition in this batch).
    """
    from pyspark.sql import Window, functions as F
    text = F.col("value").cast("string")

    def field(name):
        return F.get_json_object(text, f"$.{name}")

    final = field("state").isin("confirmed", "retracted")
    accepted = F.udf(valid, "boolean")("topic", "key", "value")
    group = F.when(~F.col("accepted"), F.concat_ws("/", F.lit("rejected"), "partition", "offset")) \
        .when(F.col("topic") == EVENTS, F.concat_ws("/", field("event_id"), final.cast("string"))) \
        .when(field("code").isNotNull(), F.concat_ws("/", field("code"), field("source_topic"),
                                                     F.coalesce(field("frame_id"), F.lit("-")))) \
        .otherwise(F.concat_ws("/", "partition", "offset"))
    newest = Window.partitionBy("topic", "key", "group").orderBy(F.desc("revision"), F.asc("offset"))
    end = F.max("offset").over(Window.partitionBy("topic", "partition")) + 1
    chosen = (frame.withColumn("accepted", accepted)
              .select("topic", "partition", "offset", "key", "value", group.alias("group"),
                      field("revision").cast("int").alias("revision"), end.alias("end"))
              .withColumn("place", F.row_number().over(newest)).where("place = 1")
              .orderBy("topic", "partition", "offset"))
    return [(r.topic, _bytes(r.key), _bytes(r.value), r.partition, r.offset, r.end)
            for r in chosen.toLocalIterator()]


def work(root, ledger, stages, stop):
    """Finalize due runs one by one. A failing run never blocks the others, and a queue error never ends the loop."""
    while not stop.is_set():
        try:
            for known in ledger.due():
                if stop.is_set():
                    return
                attempt(root, ledger, stages, stop, known)
        except Exception as error:
            log(status="queue_error", reason=type(error).__name__, detail=str(error)[:300])
        stop.wait(0.5)


def attempt(root, ledger, stages, stop, known):
    run_id = known["run"]
    try:
        observe(root, ledger, run_id)
        if not known["ended"] and archive_state(root, run_id)["state"] not in ("failed", "quarantined"):
            ledger.postpone(run_id)
            return
        result = finalize(root, run_id, ledger, stages)
        ledger.close_run(run_id)
        log(run_id=run_id, state=result["state"], reason=result["reason"])
    except Exception as error:
        if stop.is_set():
            return
        ledger.postpone(run_id)
        reason = error.reason if isinstance(error, FlywheelError) else type(error).__name__
        log(run_id=run_id, state="waiting", reason=reason, detail=str(error)[:300])


def serve(root):
    from prometheus_client import Gauge

    from analytics.metrics import Metrics
    from shared.spark import kafka_source, session, start_query

    root = root.resolve()
    metrics = Metrics(os.environ["KAFKA_BOOTSTRAP_SERVERS"], os.getenv("FLYWHEEL_METRICS_PORT", "9104"))
    pending = Gauge("robo404_finalizer_pending", "Runs not finalized or excluded yet")
    ledger, stages, stop = Ledger(root), Stages(), Event()

    def handle(frame, batch_id):
        runs, rejected = ledger.receive(reduce(frame))
        if rejected:
            log(status="rejected", count=rejected)
        for run_id in runs:
            # Late messages can still explain a run that is already closed.
            state = State(root, run_id)
            if state.terminal:
                state.write("live.json", ledger.reconcile(root, run_id, state.value["reason"]))

    def interrupt(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    spark = session("flywheel")
    worker = Thread(target=work, args=(root, ledger, stages, stop), daemon=True)
    worker.start()
    query, retry_at = None, 0
    try:
        while True:
            if query is None and time.monotonic() >= retry_at:
                query = start_query(kafka_source(spark, "finalizer"), root, "finalizer", handle)
                log(status="serving", role="finalizer")
            elif query is not None and not query.isActive:
                log(status="restarting", role="finalizer", reason=str(query.exception())[:500])
                metrics.restarts.labels("finalizer").inc()
                query, retry_at = None, time.monotonic() + RESTART_SECONDS
            elif query is not None and (progress := query.lastProgress):
                metrics.update("finalizer", progress)
            pending.set(ledger.counts().get(0, 0))
            time.sleep(0.25)
    except KeyboardInterrupt:
        log(status="stopping")
    finally:
        stop.set()
        stages.stop()
        worker.join(10)
        if query is not None:
            query.stop()
        ledger.close()
