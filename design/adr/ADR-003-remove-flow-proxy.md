# ADR-003: Remove the driver Flow proxy and its servlets

- Status: accepted
- Date: 2026-11-28
- Context documents: `design/RENOVATION_GOAL_SPARK_4.x.md` (goal statement, section 3.3), `design/RENOVATION_PLAN.md`
  (steps 0.6, 1.13–1.15), [ADR-004](ADR-004-remove-repl.md), [ADR-005](ADR-005-supported-databricks-mode.md)

## Context

`H2OContext` always starts a separate Jetty 9 server in the driver (`ProxyStarter.startFlowProxy`), for both backends,
after the H2O cluster is up. It serves:

- `H2OFlowProxyServlet`, a transparent proxy from the driver host to `spark.ext.h2o.cloud.representative` (the H2O
  leader, or the external cluster endpoint), which adds basic-auth credentials and can run its own login (hash, LDAP,
  PAM, Kerberos, the AES LDAP module);
- Sparkling Water's driver servlets (`backend/api/*`): RDD, DataFrame and H2OFrame listing and conversion, the Scala
  interpreter (ADR-004), an option reader, and `/3/shutdown`, which stops the `H2OContext` and Spark. Flow calls them;
  their Scala client traits are used by tests only. `/3/shutdown` is also reached by `h2o.cluster().shutdown()` from a
  PySparkling session (`py/examples/ChicagoCrimeDemo.py`), because the h2o-py client talks to the proxy.

It runs on Sparkling Water's own unrelocated `javax.servlet` + Jetty 9.4 stack and extends H2O's `Jetty9Helper`.
Spark 4 moved to `jakarta.servlet` and Jetty 11/12, and H2O-3 open source has no jakarta web server module. Porting the
proxy is the largest servlet problem in the Spark 4 port, for a UI that is not a priority.

Who talks to the proxy today:

- **PySparkling and rsparkling** connect the h2o-py and h2o-R clients to `h2oLocalClientIp/Port`, which is the proxy,
  with the configured user name and password, their own certificate options (`verify_ssl_certificates`,
  `ssl.ca.cert`) and a context path. For R on Kubernetes the host is rewritten to `127.0.0.1`, because sparklyr forwards
  the driver port to an R session that may run outside the cluster.
- **Not the Scala client**: `RestApiUtils.getClusterEndpoint` talks to `cloud.representative` directly, before the
  proxy even starts, with `H2OConf.getCredentials()` (generated credentials in `proxy.login.only` mode) and, for
  `auto.flow.ssl`, the generated certificate without hostname verification. Executors transfer chunks to each H2O node
  directly. Both work on Databricks.

The H2O nodes run their own web server (`h2o-jetty-9`) inside the executors, or inside the driver in local mode. That
server and the Sparkling Water REST extensions on it (`extensions/.../rest/api`: chunks, frame upload, log level) are
not affected. H2O 3.46.0.6 declares Jetty 9.4.11 for `h2o-jetty-9`; `core/build.gradle` raises it to `jettyVersion`
(9.4.53) by declaring the Jetty modules itself.

## Decision

1. **Remove the driver proxy and all driver servlets**: `ProxyStarter`, `water/webserver/jetty9/*` (including
   `LdapAesEncryptedBindPasswordLoginModule`), `backend/api/*` and the `ServletRegister`/`ServletBase` helpers. No
   Sparkling Water web server runs in the driver; in local mode the in-driver H2O node keeps its own. A Flow
   replacement is out of scope and needs its own ADR.
2. **Python and R clients connect to `cloud.representative` directly**, with one connection contract computed in Scala
   from the running `H2OContext` and used by Scala, Python and R alike:
   - endpoint: scheme, host, port and the normalized context path (no client-side path concatenation);
   - credentials: `getCredentials()`;
   - TLS: for `auto.flow.ssl` the generated certificate is trusted without hostname verification, as in Scala; for a
     user `jks`, `verify_ssl_certificates` and `ssl.ca.cert` apply.

   `h2oLocalClientIp/Port` and the R-on-Kubernetes `127.0.0.1` rewrite go.
3. **R on Kubernetes is not supported.** An R session outside the cluster cannot reach the H2O leader. rsparkling as a
   whole is the lowest priority of the renovation: best-effort, and its tests do not gate any step or milestone.
4. **API contract:**
   - `H2OContext.flowURL()` (Scala) stays, is marked `@deprecated`, logs a warning and returns the message "Flow UI is
     not available in Sparkling Water <version>: the driver Flow proxy was removed, see <migration guide URL>".
     `openFlow()` (Scala, R) is deprecated the same way: it logs or prints that message and opens nothing. Both are
     removed in a later major release. PySparkling, which never had them, gets none.
   - `H2OContext.toString` and the Spark UI page drop the Flow hint and link. `H2OClusterInfo` loses `flowURL` and
     `localClientIpPort`, with their readers (`SparklingWaterInfoProvider`, the `AppStatusStore` variants, the
     Databricks script on `SparklingWaterInfoPage`). `visibleFlowURL` and `getFlowUIHint` go.
   - `AzureDatabricksUtils` loses `relativeFlowURL` and no longer forces `client.web.port` to 9009.
   - `h2o.cluster().shutdown()` from Python or R now reaches H2O's own shutdown: it stops the H2O cluster, not Spark.
     Examples call `hc.stop()` and `spark.stop()` instead.
5. **Options.** Removing an option removes its getter, setter and `PROP_*` definition, so the generated Python and R
   options and the configuration docs follow.
   - Removed (driver proxy only): `flow.proxy.request.maxSize`, `flow.proxy.response.maxSize`,
     `client.flow.baseurl.override`, `proxy.login.only`, `rest.api.timeout`, `jetty.aes.login.module.key` and `.iv`.
   - Kept, passed to H2O nodes started by Sparkling Water: `flow.dir`, `flow.extra.http.headers`, `context.path`,
     `jks`, `jks.pass`, `jks.alias`, `hash.login`, `ldap.login`, `pam.login`, `kerberos.login`, `login.conf`,
     `user.name`, `auto.flow.ssl`, `base.port`. Login now always happens on the H2O nodes. For a manually started
     external cluster, and for Kubernetes auto mode (whose StatefulSet does not pass them), the user configures the
     same settings on the H2O cluster.
   - Kept, client side: `user.name` and `password` (basic auth), `verify_ssl_certificates`, `ssl.ca.cert`.
   - Kept with a narrower meaning: `client.web.port` is only the port of the in-driver H2O node in local mode.
6. **Dependencies:** `core` stops declaring the Jetty modules as dependencies (`jetty-server`, `-servlets`, `-jaas`,
   `-proxy`, `-servlet`, websocket) but keeps `jettyVersion` as a version constraint on them, so the H2O nodes'
   transitive Jetty does not fall back to 9.4.11. `h2o-jetty-9` stays.

## Consequences

- The Python or R client process itself, not only the Spark driver JVM, must reach the H2O leader's port. On Azure
  Databricks both run on the driver node, where the Scala client already reaches the leader. A client that reached
  only the exposed driver (a remote sparklyr session, a remote Jupyter kernel) needs a network change; the migration
  guide (step 5.9) states this requirement.
- `proxy.login.only` users configure the login on the H2O nodes instead; the migration guide shows how. Their old
  proxy credentials are not reused as node credentials.
- Users can no longer open Flow through Sparkling Water. The H2O nodes may still serve H2O-3's own Flow at the leader
  address; it is neither advertised nor supported.
- The standalone Flow proxy and its servlets are gone. The driver still serves the Spark UI page
  (`SparklingWaterInfoPage`) and, in local mode, the in-driver H2O node's REST port; the Spark 4 `jakarta` move
  touches only that UI page.
- Tests: cases that only exercise the proxy are deleted (`LdapProxyOnlyModeAuthTestSuite`,
  `PamProxyOnlyModeAuth*TestSuite`, `LdapAesEncryptedBindPasswordLoginModuleSuite`, `H2OContextFlowSSLTestSuite*`, the
  proxy cases of `H2OContextAuthTestSuite` and `LdapAuthTestSuite`, the servlet suites). Direct node authentication
  tests stay. New tests cover the Python client contract with custom JKS, `auto.flow.ssl`, login and a context path.
- Delivery, each step leaving the build green: step 1.13 also drops the Scala interpreter servlet from the proxy
  (ADR-004); step 1.14 removes the proxy, the servlets, the options, the Jetty declarations and every `H2OContext` use
  of the proxy address (`flowURL`/`openFlow` deprecation, `toString`, `H2OClusterInfo` and the UI page that reads it),
  and moves the clients; step 1.15 finishes `AzureDatabricksUtils`, the shutdown change, docs and examples.
