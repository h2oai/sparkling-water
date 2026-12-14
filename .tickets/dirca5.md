---
id: dirca5
status: open
type: bug
effort: normal
created: 2026-12-12T04:02:46Z
---
# R.3a Flaky 'Too large frame' in local-cluster core suites (executor file fetch)

`ConfigurationPropertiesTestSuite_HttpHeadersOnNode` and `_SetNotifyLocalViaNodeExtraProperties` (core, `local-cluster[1,1,1024]`) fail intermittently. The executor's `addFile` fetch from the driver dies with `IllegalArgumentException: Too large frame: <n>`, where `<n>` decodes to the first bytes of the streamed file (hash-login conf, hdfs conf XML, or the `PK\x03\x04` zip header of a `--jars` jar): the client reads raw stream bytes as a frame header.

Seen on JDK 11 + Spark 3.5.9 on macOS, with both H2O 3.46.0.6 and 3.46.0.11, and in a plain `spark-shell --master local-cluster[...]`, so it does not depend on the H2O version. Find the root cause (netty version on the test classpath vs Spark's, hostname/interface binding, Spark bug) before the release dry run (R.4) relies on core tests being green.