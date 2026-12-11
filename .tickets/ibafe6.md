---
id: ibafe6
status: open
type: chore
effort: easy
created: 2026-12-11T00:03:33Z
---
# 2.4b Local scoring runner: check spark-shell -i stops on failure with Scala 2.13

`ci/databricksTests/run_local.sh` passes the Scala test when its log contains the success marker. That is sound
only while `spark-shell -i` stops at the first failing statement.

Checked on Spark 3.5.9 / Scala 2.12.18 (JDK 11): a top-level throw, a throwing `check()` inside `timed(...)` and a
compile error each stop the script before the marker; a clean script prints it. Raised by Copilot on PR 5767.

Repeat the same three negative cases and the positive control with a classic `spark-shell` on Scala 2.13
(Spark 3.5 `-scala2.13` distribution, later Spark 4.x). If the REPL continues after a failure, wrap the body of
`ci/databricksTests/scoring/test.scala` (and `training/test.scala`) in one method so a failure skips the marker.

Done = result recorded in a tk note; scripts changed only if the 2.13 REPL continues after a failure.