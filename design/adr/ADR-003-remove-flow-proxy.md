# ADR-003: Remove the driver Flow proxy and its servlets

- Status: accepted
- Date: 2026-11-28
- Context documents: `design/RENOVATION_GOAL_SPARK_4.x.md` (goal statement, section 3.3), `design/RENOVATION_PLAN.md`
  (steps 0.6, 1.14, 1.15), [ADR-004](ADR-004-remove-repl.md), [ADR-005](ADR-005-supported-databricks-mode.md)

## Context

`H2OContext` always starts a Jetty 9 server in the driver (`ProxyStarter.startFlowProxy`), for both backends. It
serves:

- `H2OFlowProxyServlet`, a transparent proxy from the driver host to the H2O leader (`spark.ext.h2o.cloud.representative`),
  which adds basic-auth credentials and can run its own login (hash, LDAP, PAM, Kerberos, the AES LDAP module);
- Sparkling Water's Flow extension servlets (`backend/api/*`): RDD, DataFrame and H2OFrame listing and conversion,
  the Scala interpreter (ADR-004), an option reader and a `/3/shutdown` that stops Spark. Only Flow calls them; their
  client traits are used by tests only.

It runs on Sparkling Water's own unrelocated `javax.servlet` + Jetty 9.4 stack and extends H2O's `Jetty9Helper`.
Spark 4 moved to `jakarta.servlet` and Jetty 11/12, and H2O-3 open source has no jakarta web server module. Porting the
proxy is the largest servlet problem in the Spark 4 port, for a UI that is not a priority.

The proxy is not only for browsers. PySparkling and rsparkling connect the h2o-py and h2o-R clients to
`h2oLocalClientIp/Port`, which is the proxy. The Scala REST client (`RestApiUtils.getClusterEndpoint`) and the
executors' chunk transfer already talk to the H2O nodes directly, without the proxy, including on Databricks.

The H2O nodes run their own web server (`h2o-jetty-9`) inside the executors, or inside the driver in local mode. That
server and the Sparkling Water REST extensions on it (`extensions/.../rest/api`: chunks, frame upload, log level) are
not affected.

## Decision

1. **Remove the driver proxy and all driver servlets**: `ProxyStarter`, `water/webserver/jetty9/*` (including
   `LdapAesEncryptedBindPasswordLoginModule`), `backend/api/*` and the `ServletRegister`/`ServletBase` helpers. The
   driver runs no web server. A Flow replacement is out of scope and needs its own ADR.
2. **Python and R clients connect to the H2O leader directly**, at the endpoint the Scala REST client already uses
   (scheme, `cloud.representative`, context path, user name and password). `h2oLocalClient*` and the R-on-k8s
   `127.0.0.1` rewrite go.
3. **API contract:**
   - `H2OContext.flowURL` and `openFlow` (Scala; `openFlow` in R) stay as methods and throw
     `UnsupportedOperationException` with a pointer to the migration guide. PySparkling gets the same two methods
     with the same behaviour, so the three languages match.
   - `H2OContext.toString` and the Spark UI page lose the Flow hint and link; `H2OClusterInfo` loses `flowURL` and
     `localClientIpPort`; `visibleFlowURL` and `getFlowUIHint` go.
   - `AzureDatabricksUtils` loses `relativeFlowURL` and no longer forces `client.web.port` to 9009.
4. **Options** (the generated Python and R options follow the Scala ones):
   - Removed, driver proxy only: `spark.ext.h2o.flow.proxy.request.maxSize`, `spark.ext.h2o.flow.proxy.response.maxSize`,
     `spark.ext.h2o.client.flow.baseurl.override`, `spark.ext.h2o.proxy.login.only`,
     `spark.ext.h2o.jetty.aes.login.module.key` and `.iv`.
   - Kept, forwarded to H2O nodes: `flow.dir`, `flow.extra.http.headers`, `context.path`, `jks*`, `hash/ldap/pam/kerberos.login`,
     `login.conf`, `user.name`, `password`, `auto.flow.ssl`, `base.port`, `rest.api.timeout`. Login now always
     happens on the H2O nodes.
   - Kept with a narrower meaning: `client.web.port` is only the port of the in-driver H2O node in local mode.
5. **Dependencies:** `core` stops declaring Jetty 9 itself (`jetty-server`, `-servlets`, `-jaas`, `-proxy`, `-servlet`,
   websocket). `h2o-jetty-9` and whatever Jetty it brings stay, because the H2O nodes need them.

## Consequences

- PySparkling and rsparkling need the driver to reach the leader's port. That already holds wherever the Scala client
  works, including Azure Databricks; clusters that only exposed the driver need a network change, which the
  migration guide (step 5.9) states.
- `proxy.login.only` users must configure the login on the H2O nodes instead; the migration guide shows how.
- Users can no longer open Flow through Sparkling Water. The H2O nodes may still serve H2O-3's own Flow at the leader
  address; it is neither advertised nor supported.
- The driver opens no port and has no servlet code, so the Spark 4 `jakarta` move only touches the Spark UI page
  (`SparklingWaterInfoPage`).
- Proxy and login tests that only exercise the proxy are deleted; authentication tests move to the H2O nodes.
- Delivery: step 1.14 removes the proxy and servlets and moves the clients (decisions 1, 2, 4, 5); step 1.15 changes
  the public API and UI (decision 3).
