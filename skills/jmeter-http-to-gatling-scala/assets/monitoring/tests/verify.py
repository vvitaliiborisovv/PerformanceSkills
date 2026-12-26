"""Check only the local smoke producer and HTTPS receiver output."""
import re
import sys
from collections import Counter
from pathlib import Path

root = Path(sys.argv[1])
lines = (root / "points.txt").read_text().splitlines()
points = []
timestamps = set()

for line in lines:
    tags, fields, timestamp = re.split(r"(?<!\\) ", line)
    assert int(timestamp) not in timestamps, line
    timestamps.add(int(timestamp))
    labels = {}
    for tag in re.split(r"(?<!\\),", tags)[1:]:
        key, value = tag.split("=", 1)
        labels[key] = re.sub(r"\\([ ,=])", r"\1", value)
    assert labels["run"] == "smoke"
    assert labels["source"] == "local"
    values = dict(field.split("=") for field in fields.split(","))
    assert values["count"] == "1i" and values["error"] in {"0i", "1i"} and float(values["duration_ms"]) >= 0
    points.append((labels, values))

def key(item):
    labels, fields = item
    return (labels["scenario"], labels["record"], labels["name"], fields["error"])

assert Counter(map(key, points)) == Counter([
    ("success", "operation", r"first \ path,= проба", "0i"),
    ("success", "operation", "second", "0i"),
    ("success", "transaction", "Whole", "0i"),
    ("failure", "operation", "first", "0i"),
    ("failure", "operation", "second", "1i"),
    ("failure", "transaction", "Failed", "1i"),
    ("continue after failure", "operation", "first", "1i"),
    ("continue after failure", "operation", "second", "0i"),
    ("continue after failure", "transaction", "Continue", "1i"),
    ("nested", "operation", "outer", "0i"),
    ("nested", "operation", "inner", "0i"),
    ("nested", "transaction", "Inner/~", "0i"),
    ("nested", "transaction", "Outer", "0i"),
    ("previous", "operation", "success", "0i"),
    ("previous", "transaction", "Independent", "0i"),
    ("early", "operation", "before exit", "0i"),
    ("early", "transaction", "Early", "1i"),
    ("nested failure", "operation", "fail", "1i"),
    ("nested failure", "transaction", "Inner", "1i"),
    ("nested failure", "transaction", "Outer", "1i"),
]), points

def get_point(scenario, name):
    return next((labels, values) for labels, values in points if
                labels["scenario"] == scenario and labels["name"] == name)

labels, inner = get_point("nested", "Inner/~")
assert labels["transaction"] == "/Outer/Inner~1~0"
assert get_point("nested", "inner")[0]["transaction"] == labels["transaction"]
assert float(inner["duration_ms"]) >= 500.0
assert float(get_point("nested", "Outer")[1]["duration_ms"]) < float(inner["duration_ms"])
assert float(get_point("success", "Whole")[1]["duration_ms"]) >= 120.0
assert all(labels["protocol"] == "http" and labels["operation"] == "request"
           for labels, _ in points if labels["record"] == "operation")

def stats(mode):
    log = (root / f"{mode}.log").read_text()
    assert "test-token-local-only" not in log
    match = re.search(r"LiveMetrics seen=(\d+) sent=(\d+) dropped=(\d+) pending=(\d+) "
                      r"rejected=(\d+) overflow=(\d+) invalid=(\d+) abandoned=(\d+)", log)
    return tuple(map(int, match.groups())) if match else None

assert stats("success") == (20, 20, 0, 0, 0, 0, 0, 0)
assert stats("off") is None
assert stats("reject") == (20, 0, 20, 0, 20, 0, 0, 0)
assert "InfluxDB HTTP 503" in (root / "reject.log").read_text()
assert stats("untrusted") == (20, 0, 20, 0, 20, 0, 0, 0)
assert "SSLHandshakeException" in (root / "untrusted.log").read_text()
seen, sent, dropped, pending, rejected, overflow, invalid, abandoned = stats("overflow")
assert seen == 200 and sent > 0 and overflow > 0 and dropped == overflow and sent + dropped == seen
assert pending == rejected == invalid == abandoned == 0
print("Verified HTTPS transport, line protocol, HTTP results, transaction boundaries and exporter loss counters")
