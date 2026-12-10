---
id: oyoka9
status: closed
type: chore
effort: normal
created: 2026-11-10T23:07:35Z
---
# 1.5 Delete Spark 3.0–3.4

Step 1.5 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

Property files 3.0–3.4, `utils/src/main/scala_spark_3.0…3.4`, fold 3.5 shims into `scala_spark_others`, `supportedSparkVersions=3.5`, CI matrix, docs. Verify as 1.4.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-10T04:22:24Z

Deleted gradle-spark3.0-3.4.properties and utils scala_spark_3.0-3.4; 3.5 shims moved into utils scala_spark_others (replacing the stale others copies); selector kept for 4.x. supportedSparkVersions=3.5, k8s/databricks boundaries 3.5, CI tarballs hadoop3 only, dropped 3.0/3.1 apt-key fix, 3.4 test skip, Spark 2 HashingTF branch, pre-3.4 GLM error patterns. READMEs list 3.5 only (also removed leftover 2.x links); Dataproc tutorial on image 2.2 with SUBST_SPARK_MAJOR_VERSION. Verified: build -x check -Pspark=3.5 (only R distR fail, no R), utils+ml clean compile, ml compileTestScala, spotlessCheck.