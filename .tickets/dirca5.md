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

## Note 2026-12-15T00:44:54Z

2026-12-14 (Steve): root cause found on one Mac. It is below Spark: on that machine a TCP connection to the machine's own non-loopback address delivers bytes sent with `sendfile` ahead of bytes written just before them with `write`. Not netty, not the test classpath, not H2O, not Sparkling Water.

Why that gives "Too large frame". Spark answers a stream request with `MessageWithHeader`: the frame header goes out with a socket `write`, then the file body with `FileChannel.transferTo`, which is `sendfile`. When the body arrives first, the executor's `TransportFrameDecoder` has no stream interceptor installed yet and reads the file's first 8 bytes as a frame length. That is the `<n>` in the message: `n + 8` is exactly those 8 bytes (the decoder subtracts the length field).

Evidence, macOS 27.2.1 arm64, JDK 11.0.33, Spark 3.5.10. A VPN tunnel provider and two endpoint-security system extensions were active.

| Check | Result |
|---|---|
| `spark-shell --master 'local-cluster[1,1,1024]' --files a.conf,b.xml`, default host | every executor exits with "Unable to create executor due to Too large frame" (85 in a row) |
| same, `SPARK_LOCAL_IP=127.0.0.1 --conf spark.driver.host=127.0.0.1` | 4 of 4 runs pass |
| probe: `write` header, then `transferTo` body, non-loopback address | body first in 199 of 200 connections (JDK 11), 200 of 200 (JDK 17) |
| probe, plain `write` for the body, same address | in order, 200 of 200 |
| probe, `transferTo`, 127.0.0.1 | in order, 200 of 200 |
| same check in Python with `os.sendfile`, no JVM, non-loopback address | body first, 3 of 3 |
| probe on Linux x86-64 (kernel 7.0, JDK 11), private address and loopback | in order, 200 of 200 each |
| the two suites of this ticket, default host | pass, with one "Too large frame" task failure that Spark retried |
| the two suites, `SPARK_LOCAL_IP=127.0.0.1` | pass, no "Too large frame" |

Why it is intermittent in the suites: there the file is added after the executor is up, the fetch fails inside a task, and Spark retries the task. With `--files` the fetch happens while the executor starts, and a failure there is fatal.

The probe is `design/too-large-frame/probe/SendfileProbe.java` (no dependencies). Run it against the machine's own non-loopback address:

    java design/too-large-frame/probe/SendfileProbe.java <address> transfer 200

`bodyFirst` above 0 means the machine reorders. `write` in place of `transfer` is the control.

Not determined:
- which part of the Mac reorders: macOS itself, or one of the network or security extensions. That needs the probe rerun with them off.
- whether other Macs that show this failure have the same cause. The probe answers that in a few seconds per machine.

Consequences:
- R.4: the release job runs on Linux, where the probe is clean and `core` ran 215 tests with 0 failures twice on 2026-12-14. Nothing to fix for the dry run.
- Local workaround on an affected Mac: `SPARK_LOCAL_IP=127.0.0.1` for the `local-cluster` suites, the same idea as the loopback driver address already in `ci/databricksTests/run_local.sh`. I have not validated it for the whole `core` module, so it is not proposed as a build default.

Ticket left open until the probe has been run on a second affected machine.

## Note 2026-12-19T00:08:29Z

Probe 2026-12-18 on the Mac used for the PySparkling runs (yurra7; macOS 27.2.1, JDK 11): transfer to own non-loopback address bodyFirst 200/200; write control inOrder 200/200; transfer to 127.0.0.1 inOrder 200/200. Same signature as the 2026-12-14 machine. SPARK_LOCAL_IP=127.0.0.1 made the PySparkling MOJO pipeline tests pass (7/7) where the default host failed with 'Too large frame'. Unknown whether this is a different physical machine from the 2026-12-14 run.