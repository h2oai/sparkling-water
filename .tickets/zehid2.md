---
id: zehid2
status: closed
type: task
effort: easy
created: 2026-11-10T23:07:35Z
---
# 0.6 ADR-003 Flow UI + ADR-004 REPL removal contract

Step 0.6 of design/RENOVATION_PLAN.md (Phase 0 – Baseline, harness and decisions).

Remove `ProxyStarter`, `water/webserver/jetty9/*`, `backend/api/*`, the `repl` module and `core`'s own Jetty 9 declarations. API contract: `H2OContext.flowURL` and `openFlow` are deprecated and point to the migration guide; `H2OClusterInfo` loses `flowURL`; proxy-only options (`flow.proxy.*`, `client.flow.baseurl.override`, `proxy.login.only`, `rest.api.timeout`, `repl.*`) are removed; options passed to H2O nodes stay. See ADR-003/004. Replacement out of scope. Verify: `design/adr/ADR-003-*.md` and `ADR-004-*.md` merged and linked from this plan.

Done = ADR merged under design/adr and linked from the plan; then tk note + tk close.

## Note 2026-11-28T22:21:56Z

ADR-003 (proxy + driver servlets, py/R clients go direct to the leader) and ADR-004 (repl) written; plan 0.6/1.13/1.14 and goal doc updated; follow-up notes on oluye9, yutud2, gunwe5.