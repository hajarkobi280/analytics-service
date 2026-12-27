"""Self-contained Kafka integration check. It uses only compose.yaml and the analytics-demo project."""
import json
import os
import subprocess
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
PORT = int(os.environ.get("ANALYTICS_PORT", "8087"))
URL = f"http://127.0.0.1:{PORT}"


def compose(*args, data=None, capture=False):
    command = ["docker", "compose", "-p", "analytics-demo", "-f", "compose.yaml", *args]
    return subprocess.run(command, input=data, cwd=ROOT, check=True, text=True, timeout=310,
                          stdout=subprocess.PIPE if capture else None).stdout


def publish(topic, events):
    lines = []
    for n, kind, order, extra in events:
        doc = dict(eventId=f"example-{n}", type=kind, orderId=order,
                   occurredAt=f"2026-11-{17 + n // 4:02d}T12:00:{n:02d}Z", **extra)
        lines.append(order + "|" + json.dumps(doc))
    compose("exec", "-T", "-e", "KAFKA_HEAP_OPTS=-Xms32m -Xmx96m", "kafka",
            "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", "kafka:29092",
            "--topic", topic, "--property", "parse.key=true", "--property", "key.separator=|",
            data="\n".join(lines) + "\n")


def api(path, method="GET", status=200):
    with urlopen(Request(URL + path, method=method), timeout=10) as r:
        assert r.status == status, r.status
        return json.load(r)


def wait_for(check, label, seconds=180):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            if check():
                print("OK", label, flush=True)
                return
        except (URLError, TimeoutError, ConnectionError):
            pass
        time.sleep(2)
    raise RuntimeError("Timeout: " + label)


def main():
    if compose("ps", "--status", "running", "-q", "analytics", capture=True).strip():
        raise SystemExit("Use a fresh demo project for this test. No running service was changed.")
    compose("up", "-d", "analytics-db", "kafka", "topics")
    wait_for(lambda: bool(compose("ps", "--status", "exited", "-q", "topics", capture=True).strip()), "topic initialization", 300)
    # Some Compose versions ignore completed containers in "compose wait".
    topic_id = compose("ps", "--status", "exited", "-q", "topics", capture=True).strip()
    code = subprocess.check_output(["docker", "inspect", "-f", "{{.State.ExitCode}}", topic_id], text=True)
    if code.strip() != "0":
        raise RuntimeError("Kafka topics could not be initialized")
    count = compose("exec", "-T", "analytics-db", "psql", "-U", "analytics", "-d", "analytics_db",
                    "-Atc", "select to_regclass('events') is not null", capture=True)
    if count.strip() == "t":
        raise SystemExit("This test needs a new demo database. Existing data was preserved.")

    publish("orders", [
        (1, "OrderCreated", "demo-001", {"userId":"customer-1", "total":120.50}),
        (2, "OrderPaid", "demo-001", {"total":120.50}),
        (3, "OrderCreated", "demo-002", {"userId":"customer-2", "total":40}),
        (4, "OrderCancelled", "demo-002", {"reason":"cancelled"}),
        (5, "OrderCreated", "demo-003", {"userId":"customer-3", "total":89.25}),
        (6, "OrderPaid", "demo-003", {"total":89.25})])
    compose("up", "-d", "--no-deps", "analytics")
    summary = lambda: api("/api/analytics/summary")
    wait_for(lambda: api("/health/ready")["status"] == "UP" and summary()["ordersCreated"] == 3,
             "history published before startup")
    paid = (7, "PaymentSucceeded", "demo-001", {"paymentId":"p1","amount":120.50,"method":"CARD"})
    publish("payments", [paid, paid,
        (8, "PaymentFailed", "demo-002", {"paymentId":"p2","reason":"declined"}),
        (9, "PaymentSucceeded", "demo-003", {"paymentId":"p3","amount":89.25,"method":"CASH"}),
        (10, "PaymentSucceeded", "demo-003", {"amount":-1})])
    wait_for(lambda: summary()["revenue"] == 209.75 and api("/health/ready")["rejected"] == 1,
             "live consumption, duplicate payment, failed payment and rejection")
    compose("stop", "analytics")
    publish("shipments", [
        (11, "ShipmentCreated", "demo-001", {"shipmentId":"s1","trackingNumber":"MSOA-001"}),
        (12, "ShipmentStatusChanged", "demo-001", {"shipmentId":"s1","status":"DELIVERED"})])
    compose("up", "-d", "--no-deps", "analytics")
    events = "/api/analytics/events"
    wait_for(lambda: len(api(events)) == 11, "catch-up after downtime")
    assert len(api(events+"?type=ShipmentStatusChanged&orderId=demo-001")) == 1
    assert api(events+"?orderId=demo-002&type=PaymentSucceeded") == []
    assert len(api(events+"?limit=3&offset=10")) == 1
    try:
        api(events+"?limit=-1")
    except HTTPError as error:
        assert error.code == 400
    else:
        raise AssertionError("Invalid pagination accepted")
    expected = dict(ordersCreated=3,ordersPaid=2,ordersCancelled=1,revenue=209.75,lastEventAt="2026-11-20T12:00:12Z")
    assert summary() == expected, summary()
    before = api("/api/analytics/daily")
    assert sum(d["ordersCreated"] for d in before) == 3
    path = "/api/analytics/replay"
    api(path, "POST", 202)
    wait_for(lambda: api(path)["state"] == "COMPLETED", "replay completed")
    assert api(path)["scanned"] == 13
    assert summary() == expected and len(api(events)) == 11 and api("/api/analytics/daily") == before
    print("OK replay and daily metrics unchanged", summary(), flush=True)


if __name__ == "__main__":
    main()
