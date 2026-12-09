---
id: posku2
status: closed
type: chore
effort: easy
created: 2026-11-10T23:07:35Z
---
# 1.4 Delete Spark 2.x

Step 1.4 of design/RENOVATION_PLAN.md (Phase 1 – Shrink the surface (Spark 3.5 / Scala 2.12; `./gradlew build` green after every step)).

Property files 2.3/2.4, `core/src/main/scala_spark_2.1|2.2|2.3`, `resources_spark_2.*`, `sparkMajorVersion <= "2.4"` branches (`ml`, `examples`, `gradle/utils.gradle`), 2.x in `ci/build.gradle`, docs. Verify: `./gradlew build -x check -Pspark=3.5`.

Done = the Verify condition holds; then tk note + tk close.

## Note 2026-12-09T23:10:29Z

Deleted gradle-spark2.3/2.4.properties and core scala_spark_2.1-2.3 / resources_spark_2.1-2.3; folded core's remaining scala_spark_others/resources_spark_others into src/main and dropped getSparkSpecificResourceDir (only utils still uses getSparkSpecificSourceDir). Removed 2.x branches: ml/examples Hadoop pins, getPythonPathWorkaround + SUBST_PYTHON_PATH_WORKAROUND (doc), ci/build.gradle 2.4 Dockerfile sed, kubernetes Dockerfile >=2.4.5/>=3.0.0 conditions (always true now), Spark 2.1-2.3 warnings in H2OContext and the PySparkling Initializer, Java 7 branch in bin/sparkling-env.sh, scalaTestVersions 2.11. supportedSparkVersions starts at 3.0; kubernetesSupportSinceSpark and databricksTestSinceSpark moved to 3.0 (CI looks them up in that list); benchmarks Jenkinsfile -Pspark=3.5. Kept: CHANGELOG, migration guide, old saved test models, version-string parsing tests, booklet (stale as a whole). Verified: build -x check -Pspark=3.5 green except :sparkling-water-r(-cran):distR (R not installed locally); spotlessCheck green; -Pspark=3.0 configures; -Pspark=2.4 fails (no properties file).