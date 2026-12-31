"""Run only the two worker-kill cases, then display the evidence from their JUnit report."""
from pathlib import Path
import subprocess
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[2]
REPORT = ROOT / "gateway/build/test-results/test/TEST-com.artguard.gateway.RecoveryTest.xml"


def traces(report):
    suite = ElementTree.parse(report)
    cases = suite.findall("testcase")
    if len(cases) != 2 or any(case.find(tag) is not None for case in cases
                              for tag in ("skipped", "failure", "error")):
        raise SystemExit("Expected two successful worker-kill cases")
    for topic in ("jvm-before-commit", "jvm-after-commit"):
        lines = [line for output in suite.iter("system-out") for line in (output.text or "").splitlines()
                 if line.startswith(topic + " owner_pid=")]
        if len(lines) != 1:
            raise SystemExit(f"Expected one replay trace for {topic}")
        print(lines[0])


if __name__ == "__main__":
    gradle = "bash", "gradlew"
    if not (ROOT / "gradle/wrapper/gradle-wrapper.jar").is_file():
        gradle = ("gradle",)
    subprocess.run([*gradle, ":gateway:test", "--rerun", "--tests",
                    "com.artguard.gateway.RecoveryTest.killWorkerAtCommitBoundary"],
                   cwd=ROOT, check=True)
    traces(REPORT)
