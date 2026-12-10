---
id: mosad4
status: open
type: bug
effort: normal
created: 2026-12-10T03:44:29Z
---
# 5.7a Spark 3.5 on EMR 7.x: benchmarks and EMR templates

`gradle-spark3.5.properties` sets `supportedEmrVersion=emr-6.10.0`, which ships Spark 3.3.1, not 3.5.
The value feeds the benchmark Terraform setup (`benchmarks/build.gradle`), the EMR templates
(`templates/build.gradle`) and the docs (`doc/build.gradle`).

Since 1.4 (delete Spark 2.x) `ci/Jenkinsfile-benchmarks` runs with `-Pspark=3.5`, so the benchmark
jobs provision EMR 6.10.0 and fail at `H2OContext.getOrCreate()` with a Spark version mismatch.
Found by Codex review of PR 5786.

Work: set `supportedEmrVersion` to an EMR 7.x release that ships Spark 3.5 and make the benchmark
and template scripts work on it (EMR 7 moves to Amazon Linux 2023 and Java 17).

Done = a benchmark job starts on the EMR 7.x cluster and gets past `H2OContext.getOrCreate()`;
generated EMR templates and docs name the same EMR release.