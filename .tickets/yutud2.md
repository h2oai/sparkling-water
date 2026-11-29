---
id: yutud2
status: open
type: task
effort: hard
created: 2026-11-10T23:07:36Z
---
# 1.14 Remove the driver Flow proxy and servlets

Step 1.14 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

(ADR-003). Delete `ProxyStarter`, `water/webserver/jetty9/*`, the rest of `backend/api/*`, the proxy-only options and their `PROP_*` definitions, the Jetty declarations in `core/build.gradle` (keep `jettyVersion` as a constraint; check the resolved Jetty in the assembly). Change every `H2OContext` use of the proxy address: `flowURL`/`openFlow` deprecated, `toString`, `H2OClusterInfo`, its providers, status stores and the UI page. PySparkling and rsparkling connect through the shared connection contract (endpoint, credentials, TLS). Delete proxy-only tests and proxy cases, keep direct node auth tests, add Python client tests for custom JKS, `auto.flow.ssl`, login and a context path. Verify: `:sparkling-water-core:test :sparkling-water-core:integTest :sparkling-water-py:testPython`; a test asserts no proxy listener starts while the local H2O REST server works. rsparkling (`:sparkling-water-r:test`) is best-effort.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-11-28T22:21:56Z

ADR-003: also move PySparkling (H2OContext.py __h2o_connect) and rsparkling (H2OContext.R) from h2oLocalClientIp/Port (the proxy) to the leader endpoint RestApiUtils.getClusterEndpoint uses; drop the R-on-k8s 127.0.0.1 rewrite, proxy.login.only, flow.proxy.*, client.flow.baseurl.override, AES login module options, Azure client.web.port=9009 forcing and ShutdownServlet. Keep h2o-jetty-9 for the H2O nodes.

## Note 2026-11-29T00:29:16Z

Review of PR 5778: supersedes the earlier note: flowURL/openFlow deprecated, not throwing; rest.api.timeout removed; Jetty version kept as constraint; R on k8s dropped, R tests best-effort.