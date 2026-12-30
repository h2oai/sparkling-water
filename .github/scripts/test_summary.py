"""Write a table of test results to the job summary. Fails when a row has no results.

Usage: test_summary.py TITLE LABEL=GLOB [LABEL=GLOB...]
The files are JUnit XML reports, or testthat logs when the name ends in .log.
"""

import glob
import os
import re
import sys
import xml.etree.ElementTree as ET

TESTTHAT = re.compile(r"\[ FAIL (\d+) \| WARN \d+ \| SKIP (\d+) \| PASS (\d+) \]")


def read_junit(path, failures):
    failed = skipped = passed = 0
    for case in ET.parse(path).getroot().iter("testcase"):
        if case.find("failure") is not None or case.find("error") is not None:
            failed += 1
            failures.append(f"{case.get('classname')}: {case.get('name')}")
        elif case.find("skipped") is not None:
            skipped += 1
        else:
            passed += 1
    return failed, skipped, passed


def read_testthat(path):
    with open(path, errors="replace") as f:
        results = TESTTHAT.findall(f.read())
    return tuple(map(int, results[-1])) if results else (0, 0, 0)


title = sys.argv[1]
lines = [f"### {title}", "", "| Tests | Passed | Failed | Skipped |", "| --- | ---: | ---: | ---: |"]
failures, missing = [], []

for row in sys.argv[2:]:
    label, pattern = row.split("=", 1)
    counts = [read_testthat(p) if p.endswith(".log") else read_junit(p, failures) for p in glob.glob(pattern)]
    failed, skipped, passed = map(sum, zip(*counts)) if counts else (0, 0, 0)
    lines.append(f"| {label} | {passed} | {failed} | {skipped} |")
    if failed + passed == 0:
        missing.append(label)

lines += [""] + [f"- `{name}`" for name in failures]
print("\n".join(lines))
with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
    summary.write("\n".join(lines) + "\n")

if missing:
    raise SystemExit(f"No test ran for: {', '.join(missing)}")
