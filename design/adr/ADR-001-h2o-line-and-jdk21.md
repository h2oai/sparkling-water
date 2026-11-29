# ADR-001: H2O-3 line and JDK 21

- Status: accepted
- Date: 2026-11-29
- Context documents: `design/RENOVATION_GOAL_SPARK_4.x.md` (section 1, H2O-3 availability, risks),
  `design/jdk21-spike-2026-11.md`, [ADR-005](ADR-005-supported-databricks-mode.md), `design/RENOVATION_PLAN.md`
  (steps 0.7, 4.5)

## Context

- Sparkling Water is pinned to open-source H2O-3 3.46.0.6, the last open-source release that supports Sparkling Water.
  It supports Java 8–17 and refuses to start on other versions.
- DBR 16.4 LTS (M1) and 17.3 LTS (M2) run JDK 17. DBR 18 LTS defaults to JDK 21 and DBR 19 supports JDK 21 only, so M3
  needs the internal backend's H2O nodes to run on Java 21.
- H2O-3 Secure, a commercial line with Java 21 support, is available to this project.
- The spike (`design/jdk21-spike-2026-11.md`) ran the released 3.46.0.6 on JDK 21 and Spark 3.5.9. With H2O's own
  argument `-allow_unsupported_java`, H2O runs its Java self-check, starts, and passes GBM and GLM training, prediction,
  MOJO save, load and scoring, and frame round trips, with H2O nodes in the driver or in executors. That argument is
  passed by Sparkling Water, so it needs no cluster JVM option (ADR-005 decision 5). The system property
  `sys.ai.h2o.debug.allowJavaVersions` works too, but needs a JVM option or a `System.setProperty` in every JVM before
  H2O starts.
- MOJO scoring (`h2o-genmodel`) has no Java version check.

## Decision

1. **M1–M3 target open-source H2O-3 3.46.0.6.** The H2O-3 version stays a single build property (`h2oMajorVersion`,
   `h2oBuild`).
2. **On Java 21 Sparkling Water passes `-allow_unsupported_java` to every H2O node it starts** (internal backend
   workers, the local-mode node, nodes started by the external backend launcher). The Java versions it does this for
   are an explicit list in one place, today `21`; other versions above 17 still fail. It logs one warning that Java 21
   is not certified for H2O-3 3.46.0.6. There is no user option for it; users can still pass the argument themselves
   through `spark.ext.h2o.extra.properties` for a manually started external cluster.
3. **No JVM options**: Sparkling Water does not set `sys.ai.h2o.debug.*` properties or rely on cluster JVM options for
   Java 21.
4. **H2O-3 Secure is the planned successor**, adopted in a separate later step (5.12) once M3 works: it swaps the
   H2O-3 dependency behind the same build property and drops decision 2 if Secure certifies Java 21.
5. **Verification**: step 4.5 runs the H2O-dependent suites on JDK 21, XGBoost included, on Linux; step 4.7 runs the
   Databricks training suite on DBR 18 LTS and 19 (M3).

## Consequences

- Training on DBR 18/19 runs H2O-3 on a Java version H2O.ai did not certify for 3.46.0.6. The H2O self-check guards
  the low-level assumptions (Unsafe, class weaving, serialization) at every node start; defects beyond it are found by
  the 4.5 and 4.7 suites or by users. The docs (step 5.9) state this for JDK 21.
- No change for M1 and M2 (JDK 17); scoring needs nothing on any JDK.
- External clusters started outside Sparkling Water on Java 21 need the same argument; the docs say so.
- Moving to H2O-3 Secure later touches the dependency coordinates, licensing of the published artifacts and the
  release process; step 5.12 decides those, with its own ADR if the distribution model changes.
