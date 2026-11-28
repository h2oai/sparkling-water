---
id: yutud2
status: open
type: task
effort: hard
created: 2026-11-10T23:07:36Z
---
# 1.14 Remove the driver Flow proxy and servlets

Step 1.14 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

Delete `ProxyStarter`, `water/webserver/jetty9/*`, the rest of `backend/api/*`, proxy-only tests (`LdapProxyOnlyModeAuthTestSuite`, `LdapAuthTestSuite`, `LdapAesEncryptedBindPasswordLoginModuleSuite`, SSL-proxy suites), driver Jetty 9 dependencies in `core/build.gradle` (H2O's own `h2o-jetty-9` transitive stays). Node-forwarded `flow.*` options stay. Verify: `:sparkling-water-core:test`; `H2OContextTestSuite` asserts no driver Jetty server is started.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-11-28T22:21:56Z

ADR-003: also move PySparkling (H2OContext.py __h2o_connect) and rsparkling (H2OContext.R) from h2oLocalClientIp/Port (the proxy) to the leader endpoint RestApiUtils.getClusterEndpoint uses; drop the R-on-k8s 127.0.0.1 rewrite, proxy.login.only, flow.proxy.*, client.flow.baseurl.override, AES login module options, Azure client.web.port=9009 forcing and ShutdownServlet. Keep h2o-jetty-9 for the H2O nodes.