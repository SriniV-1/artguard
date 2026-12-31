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
    total = 0
    for suite in suites:
        if not suite.get("name", "").endswith((".RecoveryTest", ".ListenerTest")):
            continue
        for case in suite.iter("testcase"):
            if any(case.find(tag) is not None for tag in ("skipped", "failure", "error")):
                raise ValueError("Incomplete test: " + case.attrib["name"])
            total += 1
        for output in suite.iter("system-out"):
            for match in SUMMARY.finditer(output.text or ""):
                found[match[1]] = match[0]
    if total < 8 or set(found) != EXPECTED:
        raise ValueError(f"Incomplete gateway suite: {total} cases, summaries {sorted(found)}")
    print(f"Gateway reliability tests passed: {total}")
    for key in sorted(found):
        print(found[key])


if __name__ == "__main__":
    check(sys.argv[1])
