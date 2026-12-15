"""Summarise JUnit XML reports in the job summary. Fails when no test ran.

Usage: test_summary.py TITLE GLOB [GLOB...]
"""

import glob
import os
import sys
import xml.etree.ElementTree as ET

title, patterns = sys.argv[1], sys.argv[2:]
total = skipped = 0
failures = []

for path in sorted({p for pattern in patterns for p in glob.glob(pattern, recursive=True)}):
    for case in ET.parse(path).getroot().iter("testcase"):
        total += 1
        skipped += case.find("skipped") is not None
        if case.find("failure") is not None or case.find("error") is not None:
            failures.append(f"{case.get('classname')}: {case.get('name')}")

passed = total - skipped - len(failures)
lines = [
    f"### {title}",
    "",
    "| Passed | Failed | Skipped | Total |",
    "| ---: | ---: | ---: | ---: |",
    f"| {passed} | {len(failures)} | {skipped} | {total} |",
    "",
]
lines += [f"- `{name}`" for name in failures]

print("\n".join(lines))
with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as summary:
    summary.write("\n".join(lines) + "\n")

if total == 0:
    raise SystemExit("No test results found.")
