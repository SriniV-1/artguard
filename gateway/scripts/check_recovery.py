"""Reject absent or skipped recovery cases and expose the controlled replay measurements."""
from pathlib import Path
import re
import sys
from xml.etree import ElementTree

EXPECTED = {"before-commit", "after-commit"}
SUMMARY = re.compile(
    r"(before-commit|after-commit) accepted=100 processed=100 failures=0 "
    r"send_errors=0 lag=0 recovery_ms=\d+ p95_ms=\d+ p99_ms=\d+"
)


def check(directory):
    suites = [ElementTree.parse(path).getroot() for path in Path(directory).glob("TEST-*.xml")]
    found = {}
    traces = {}
    total = 0
    for suite in suites:
        if not suite.get("name", "").endswith((".RecoveryTest", ".ListenerTest", ".BroadcastThrottleTest")):
            continue
        for case in suite.iter("testcase"):
            if any(case.find(tag) is not None for tag in ("skipped", "failure", "error")):
                raise ValueError("Incomplete test: " + case.attrib["name"])
            total += 1
        for output in suite.iter("system-out"):
            for line in (output.text or "").splitlines():
                if line.startswith(("jvm-before-commit owner_pid=", "jvm-after-commit owner_pid=")):
                    topic, *fields = line.split()
                    data = dict(pair.split("=", 1) for pair in fields)
                    if (data["visible_before_kill"] != str(int(topic == "jvm-after-commit"))
                            or data["owner_pid"] == data["survivor_pid"]
                            or data["replayed_offset"] != "0"
                            or any(data[key] != "1" for key in ("committed_offset", "receipts", "observations"))):
                        raise ValueError("Invalid process recovery trace for " + topic)
                    traces[topic] = line
            for match in SUMMARY.finditer(output.text or ""):
                found[match[1]] = match[0]
    if total < 12 or set(found) != EXPECTED or len(traces) != 2:
        raise ValueError(f"Incomplete gateway suite: {total} cases, summaries {sorted(found)}")
    print(f"Gateway reliability tests passed: {total}")
    found.update(traces)
    for key in sorted(found):
        print(found[key])


if __name__ == "__main__":
    check(sys.argv[1])
