Change Log
==========
v3.46.0.11-1 (unreleased)
-------------------------
Downloads:

   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.11-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.11-1-3.5/index.html>`__

This is the last Sparkling Water release built on open-source H2O-3. The next release moves to H2O-3 Secure.

-  Improvement

   -  Upgrade H2O to 3.46.0.11 (adds the GLM parameters ``control_variables`` and ``remove_offset_effects``)
   -  Upgrade the MOJO2 runtime to 2.9.3 (updated Apache Commons dependencies)
   -  EMR Terraform templates default to ``emr-7.0.0`` (Spark 3.5.0) and pin all Spark processes to Java 8
   -  EMR Terraform templates: AWS provider 6.x, SSO credentials, resource tags, gp3 disks, private subnets and an existing S3 bucket

-  Bug

   -  PySparkling no longer imports ``pkg_resources``, which recent ``setuptools`` releases removed
   -  JMH no longer leaks from H2O-3 into the Sparkling Water assemblies
   -  The Kubernetes Spark base images build from ``eclipse-temurin:11-jre-jammy``; the ``openjdk`` images are no longer published

-  Task

   -  Drop Spark 2.3, 2.4 and 3.0 to 3.4. Users of those Spark versions stay on 3.46.0.6-1.

-  Known issues

   -  ``H2OMOJOPipelineModel``: two pipelines loaded in one JVM with the same uid share one scoring backend, so one of them scores with the other's MOJO. Pipelines created with ``createFromMojo(path)`` get a random uid and are not affected.
   -  External backend: ``Long`` values above 2^53 lose precision when sent to H2O.
   -  ``NullableMatrixArrayParam`` saves a non-square matrix (for example DeepLearning ``initialWeights``) with swapped dimensions, so the saved pipeline fails to load.
   -  ``H2OWord2Vec`` has no ``preTrained`` parameter.
   -  The Spark to H2OFrame data exchange test suite has not run since 2020; re-enabled, 82 of 462 tests fail and are not yet triaged.
   -  Java 17: besides Spark's standard ``--add-opens`` options, the Spark driver and executors need ``--add-exports=java.base/sun.net.www.protocol.http=ALL-UNNAMED --add-exports=java.base/sun.net.www.protocol.https=ALL-UNNAMED``, for example in ``spark.driver.extraJavaOptions`` and ``spark.executor.extraJavaOptions``. Sparkling Water creates these URL handlers directly; without the options, ``H2OContext.getOrCreate()`` fails with ``IllegalAccessError``, and with them on the driver only, converting a DataFrame to an H2OFrame fails on the executors.

v3.46.0.6-1 (2024-11-18)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.6-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.6-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.6-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.6-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.6-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.6-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.6-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.6-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.6-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.6-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.6-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.6-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.6-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.6-1-3.4/index.html>`__
   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.6-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.6-1-3.5/index.html>`__

-  Improvement

   -  `#5748 <https://github.com/h2oai/sparkling-water/issues/5748>`__ - Upgrade H2O to 3.46.0.6

-  Task

   -  `#5753 <https://github.com/h2oai/sparkling-water/issues/5753>`__ - Remove HGLM parameters from the GLM algorithm

v3.46.0.5-1 (2024-09-30)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.5-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.5-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.5-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.5-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.5-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.5-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.5-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.5-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.5-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.5-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.5-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.5-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.5-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.5-1-3.4/index.html>`__
   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.5-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.5-1-3.5/index.html>`__

-  Improvement

   -  `#5742 <https://github.com/h2oai/sparkling-water/issues/5742>`__ - Upgrade H2O to 3.46.0.5

v3.46.0.4-1 (2024-07-18)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.4-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.4-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.4-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.4-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.4-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.4-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.4-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.4-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.4-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.4-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.4-1-3.4/index.html>`__
   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.4-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.4-1-3.5/index.html>`__

-  Improvement

   -  `#5735 <https://github.com/h2oai/sparkling-water/issues/5735>`__ - Upgrade H2O to 3.46.0.4

v3.46.0.3-1 (2024-06-18)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.3-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.3-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.3-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.3-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.3-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.3-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.3-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.3-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.3-1-3.4/index.html>`__
   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.3-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.3-1-3.5/index.html>`__

-  Improvement

   -  `#5732 <https://github.com/h2oai/sparkling-water/issues/5732>`__ - Upgrade H2O to 3.46.0.3

v3.46.0.2-1 (2024-06-17)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.2-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.2-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.2-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.2-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.2-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.2-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.2-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.2-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.2-1-3.4/index.html>`__
   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.2-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.2-1-3.5/index.html>`__

-  Improvement

   -  `#5729 <https://github.com/h2oai/sparkling-water/issues/5729>`__ - Upgrade H2O to 3.46.0.2
   -  `#5727 <https://github.com/h2oai/sparkling-water/issues/5727>`__ - add missing import to R's NAMESPACE
   -  `#5725 <https://github.com/h2oai/sparkling-water/issues/5725>`__ - Expose UUID for MOJO2

v3.46.0.1-1 (2024-04-08)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.46.0.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.46.0.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.46.0.1-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.1-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.46.0.1-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.1-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.46.0.1-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.1-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.46.0.1-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.1-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.46.0.1-1-3.4/index.html>`__
   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.1-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.46.0.1-1-3.5/index.html>`__

-  Improvement

   -  `#5716 <https://github.com/h2oai/sparkling-water/issues/5716>`__ - Upgrade H2O to 3.46.0.1
   -  `#5678 <https://github.com/h2oai/sparkling-water/issues/5678>`__ - Upgrade Jetty to 9.4.53.v20231009
   -  `#5705 <https://github.com/h2oai/sparkling-water/issues/5705>`__ - Update Python version scheme inside setup.py
   -  `#5695 <https://github.com/h2oai/sparkling-water/issues/5695>`__ - Add Python PEP517 support

v3.44.0.3-1 (2023-12-23)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.44.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.44.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.44.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.44.0.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.44.0.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.44.0.3-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.44.0.3-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.44.0.3-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.44.0.3-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.44.0.3-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.44.0.3-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.44.0.3-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.44.0.3-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.44.0.3-1-3.4/index.html>`__
   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.44.0.3-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.44.0.3-1-3.5/index.html>`__

-  Improvement

   -  `#5703 <https://github.com/h2oai/sparkling-water/issues/5703>`__ - Upgrade H2O to 3.44.0.3
   -  `#5699 <https://github.com/h2oai/sparkling-water/issues/5699>`__ - Scala 2.13 preparations - part 1

v3.44.0.2-1 (2023-11-23)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.44.0.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.44.0.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.44.0.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.44.0.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.44.0.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.44.0.2-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.44.0.2-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.44.0.2-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.44.0.2-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.44.0.2-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.44.0.2-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.44.0.2-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.44.0.2-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.44.0.2-1-3.4/index.html>`__
   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.44.0.2-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.44.0.2-1-3.5/index.html>`__

-  Improvement

   -  `#5690 <https://github.com/h2oai/sparkling-water/issues/5690>`__ - Upgrade H2O to 3.44.0.2

v3.44.0.1-1 (2023-10-26)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.44.0.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.44.0.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.44.0.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.44.0.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.44.0.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.44.0.1-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.44.0.1-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.44.0.1-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.44.0.1-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.44.0.1-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.44.0.1-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.44.0.1-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.44.0.1-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.44.0.1-1-3.4/index.html>`__
   - for Spark 3.5: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.44.0.1-1-3.5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.5/3.44.0.1-1-3.5/index.html>`__

-  Improvement

   -  `#5674 <https://github.com/h2oai/sparkling-water/issues/5674>`__ - Upgrade H2O to 3.44.0.1
   -  `#5670 <https://github.com/h2oai/sparkling-water/issues/5670>`__ - Add Spark 3.5 support
   -  `#5676 <https://github.com/h2oai/sparkling-water/issues/5676>`__ - Add support for Python 3.10
   -  `#5679 <https://github.com/h2oai/sparkling-water/issues/5679>`__ - Add support for Python 3.11


v3.42.0.4-1 (2023-10-16)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.42.0.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.42.0.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.42.0.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.42.0.4-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.42.0.4-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.42.0.4-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.42.0.4-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.42.0.4-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.42.0.4-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.42.0.4-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.42.0.4-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.42.0.4-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.42.0.4-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.42.0.4-1-3.4/index.html>`__

-  Improvement

   -  `#5667 <https://github.com/h2oai/sparkling-water/issues/5667>`__ - Upgrade H2O to 3.42.0.4
   -  `#5669 <https://github.com/h2oai/sparkling-water/issues/5669>`__ - Fix Spark 3.4 Docker image building
   -  `#5662 <https://github.com/h2oai/sparkling-water/pull/5662>`__ - Fix ARM MacOS build
   -  `#5650 <https://github.com/h2oai/sparkling-water/issues/5650>`__ - Remove text mentioning JIRA

v3.42.0.3-1 (2023-09-06)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.42.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.42.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.42.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.42.0.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.42.0.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.42.0.3-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.42.0.3-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.42.0.3-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.42.0.3-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.42.0.3-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.42.0.3-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.42.0.3-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.42.0.3-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.42.0.3-1-3.4/index.html>`__

-  Improvement

   -  `#5659 <https://github.com/h2oai/sparkling-water/issues/5659>`__ - Upgrade H2O to 3.42.0.3
   -  `#5656 <https://github.com/h2oai/sparkling-water/issues/5656>`__ - Add Documentation Link for Spark 3.4 to Python Package Description

v3.42.0.2-1 (2023-07-26)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.42.0.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.42.0.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.42.0.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.42.0.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.42.0.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.42.0.2-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.42.0.2-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.42.0.2-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.42.0.2-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.42.0.2-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.42.0.2-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.42.0.2-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.42.0.2-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.42.0.2-1-3.4/index.html>`__

-  Improvement

   -  `#5651 <https://github.com/h2oai/sparkling-water/issues/5651>`__ - Upgrade H2O to 3.42.0.2
   -  `#5648 <https://github.com/h2oai/sparkling-water/issues/5648>`__ - Upgrade Spark in Testing Images to 3.4.1 and 3.2.4
   -  `#5646 <https://github.com/h2oai/sparkling-water/issues/5646>`__ - Avoid CVE-2019-10086 by upgrading MOJO2 lib

v3.42.0.1-1 (2023-06-28)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.42.0.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.42.0.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.42.0.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.42.0.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.42.0.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.42.0.1-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.42.0.1-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.42.0.1-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.42.0.1-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.42.0.1-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.42.0.1-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.42.0.1-1-3.3/index.html>`__
   - for Spark 3.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.42.0.1-1-3.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.4/3.42.0.1-1-3.4/index.html>`__

-  Bug

   -  `#5642 <https://github.com/h2oai/sparkling-water/issues/5642>`__ - Upgrade H2O to 3.42.0.1
   -  `#5643 <https://github.com/h2oai/sparkling-water/issues/5643>`__ - Fix release process ignoring Nexus upload errors

-  Improvement

   -  `#5644 <https://github.com/h2oai/sparkling-water/issues/5644>`__ - New issue template
   -  `#5631 <https://github.com/h2oai/sparkling-water/issues/5631>`__ - Extend Spark 2.3 support, remove Spark 2.1-2.2 leftovers
   -  `#3028 <https://github.com/h2oai/sparkling-water/issues/3028>`__ - Upgrade version to 3.40.1.1-1

-  New Feature

   -  `#5618 <https://github.com/h2oai/sparkling-water/issues/5618>`__ - Spark 3.4 support

-  Task

   -  `#5628 <https://github.com/h2oai/sparkling-water/issues/5628>`__ - Adjust to h2o-3 changes : loglikelihood metric, python build env
   -  `#5622 <https://github.com/h2oai/sparkling-water/issues/5622>`__ - Remove Python 2.7 support

v3.40.0.4-1 (2023-05-05)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.40.0.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.40.0.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.40.0.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.40.0.4-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.40.0.4-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.40.0.4-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.40.0.4-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.40.0.4-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.40.0.4-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.40.0.4-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.40.0.4-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.40.0.4-1-3.3/index.html>`__

-  Improvement

   -  `#2880 <https://github.com/h2oai/sparkling-water/issues/2880>`__ - Upgrade H2O to 3.40.0.4

v3.40.0.3-1 (2023-05-02)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.40.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.40.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.40.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.40.0.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.40.0.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.40.0.3-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.40.0.3-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.40.0.3-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.40.0.3-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.40.0.3-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.40.0.3-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.40.0.3-1-3.3/index.html>`__

-  Improvement

   -  `#2881 <https://github.com/h2oai/sparkling-water/issues/2881>`__ - Upgrade H2O to 3.40.0.3
   -  `#2882 <https://github.com/h2oai/sparkling-water/issues/2882>`__ - Fix Snyk scans
   -  `#2883 <https://github.com/h2oai/sparkling-water/issues/2883>`__ - AES encrypted ldap bind password jetty login module

-  Task

   -  `#3006 <https://github.com/h2oai/sparkling-water/issues/3006>`__ - Upgrade Gradle to version 7.6

v3.40.0.2-1 (2023-03-21)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.40.0.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.40.0.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.40.0.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.40.0.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.40.0.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.40.0.2-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.40.0.2-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.40.0.2-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.40.0.2-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.40.0.2-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.40.0.2-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.40.0.2-1-3.3/index.html>`__

-  Improvement

   -  `#2884 <https://github.com/h2oai/sparkling-water/issues/2884>`__ - Temporary ignoring of pam unstable tests
   -  `#2886 <https://github.com/h2oai/sparkling-water/issues/2886>`__ - Upgrade to H2O 3.40.0.2
   -  `#2889 <https://github.com/h2oai/sparkling-water/issues/2889>`__ - Improve DAI Mojo tests
   -  `#2890 <https://github.com/h2oai/sparkling-water/issues/2890>`__ - Refresh README

v3.40.0.1-1 (2023-02-24)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.40.0.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.40.0.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.40.0.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.40.0.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.40.0.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.40.0.1-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.40.0.1-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.40.0.1-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.40.0.1-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.40.0.1-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.40.0.1-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.40.0.1-1-3.3/index.html>`__

-  Bug

   -  `#2887 <https://github.com/h2oai/sparkling-water/issues/2887>`__ -  Bug in writing CV mojos (loop index not used)
   -  `#2960 <https://github.com/h2oai/sparkling-water/issues/2960>`__ - Integration test suite sometimes fails

-  New Feature

   -  `#2888 <https://github.com/h2oai/sparkling-water/issues/2888>`__ - Add  "proxy only" authentication mode

-  Improvement

   -  `#3027 <https://github.com/h2oai/sparkling-water/issues/3027>`__ - Uprade to H2O 3.40.0.1
   -  `#3026 <https://github.com/h2oai/sparkling-water/issues/3026>`__ - Add Support for Python 3.9
   -  `#2900 <https://github.com/h2oai/sparkling-water/issues/2900>`__ -  Remove namedMojoOutputColumns from API
   -  `#2894 <https://github.com/h2oai/sparkling-water/issues/2894>`__ - Update Spark in Docker Images to 3.2.3
   -  `#3021 <https://github.com/h2oai/sparkling-water/issues/3021>`__ - Update Spark in Docker Images to 3.3.2

-  Engineering Story

   -  `#2899 <https://github.com/h2oai/sparkling-water/issues/2899>`__ - Deprecate Support for Apache  Spark 2.3
   -  `#2898 <https://github.com/h2oai/sparkling-water/issues/2898>`__ - Fix DBC tests
   -  `#3017 <https://github.com/h2oai/sparkling-water/issues/3017>`__ - Upgrade Sparkling Water Snapshot Version to 3.40.0.1-1-SNAPSHOT

v3.38.0.4-1 (2023-01-06)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.38.0.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.38.0.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.38.0.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.38.0.4-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.38.0.4-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.38.0.4-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.38.0.4-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.38.0.4-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.38.0.4-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.38.0.4-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.38.0.4-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.38.0.4-1-3.3/index.html>`__

-  Engineering Story

   -  `#2897 <https://github.com/h2oai/sparkling-water/issues/2897>`__ - Use Java 11 in Jenkins CI

-  Improvement

   -  `#2896 <https://github.com/h2oai/sparkling-water/issues/2896>`__ - Upgrade to H2O 3.38.0.4

-  Bug

   -  `#2895 <https://github.com/h2oai/sparkling-water/issues/2895>`__ - Remove Transient Dependency to numpy during H2OContext.getOrCreate() in pysparkling
   -  `#2893 <https://github.com/h2oai/sparkling-water/issues/2893>`__ - Fix Authorization of Cluster Owner

v3.38.0.3-1 (2022-11-24)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.38.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.38.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.38.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.38.0.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.38.0.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.38.0.3-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.38.0.3-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.38.0.3-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.38.0.3-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.38.0.3-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.38.0.3-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.38.0.3-1-3.3/index.html>`__

-  Engineering Story

   -  `#2892 <https://github.com/h2oai/sparkling-water/issues/2892>`__ - Remove Outdated Roadmap

-  Improvement

   -  `#3025 <https://github.com/h2oai/sparkling-water/issues/3025>`__ - Upgrade to H2O 3.38.0.3
   -  `#3023 <https://github.com/h2oai/sparkling-water/issues/3023>`__ - Adding prediction interval option to MOJOs in H2OMOJOSettings when using pysparkling

-  New Feature

   -  `#3024 <https://github.com/h2oai/sparkling-water/issues/3024>`__ - Improvement in overall scoring performance for DAI mojo's 
   -  `#3019 <https://github.com/h2oai/sparkling-water/issues/3019>`__ - Add PAM Authentication

v3.38.0.2-1 (2022-11-01)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.38.0.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.38.0.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.38.0.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.38.0.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.38.0.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.38.0.2-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.38.0.2-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.38.0.2-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.38.0.2-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.38.0.2-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.38.0.2-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.38.0.2-1-3.3/index.html>`__

-  Improvement

   -  `#3022 <https://github.com/h2oai/sparkling-water/issues/3022>`__ - Upgrade to H2O 3.38.0.2

-  New Feature

   -  `#3020 <https://github.com/h2oai/sparkling-water/issues/3020>`__ - Expose splinesNonNegative parameter on H2OGAM

-  Bug

   -  `#2998 <https://github.com/h2oai/sparkling-water/issues/2998>`__ - SW cannot be started in Windows environment

v3.38.0.1-1 (2022-09-22)
------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.38.0.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.38.0.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.38.0.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.38.0.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.38.0.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.38.0.1-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.38.0.1-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.38.0.1-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.38.0.1-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.38.0.1-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.38.0.1-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.38.0.1-1-3.3/index.html>`__

-  Improvement

   -  `#3015 <https://github.com/h2oai/sparkling-water/issues/3015>`__ - Remove Deprecated Parameters on H2ODeepLearning
   -  `#3016 <https://github.com/h2oai/sparkling-water/issues/3016>`__ - Upgrade to H2O 3.38.0.1
   -  `#2980 <https://github.com/h2oai/sparkling-water/issues/2980>`__ - Improve ipv6 handling
   -  `#3722 <https://github.com/h2oai/sparkling-water/issues/3722>`__ - Remove code related to H2OClient from SW codebase

-  New Feature

   -  `#3013 <https://github.com/h2oai/sparkling-water/issues/3013>`__ - Add Ability to Calculate Contributions for Transformed Features On H2OMOJOPipelineModel
   -  `#3001 <https://github.com/h2oai/sparkling-water/issues/3001>`__ - Add Extended Isolation Forest to SW API

-  Engineering Story

   -  `#3012 <https://github.com/h2oai/sparkling-water/issues/3012>`__ - Fix GBM MOJO Test in Python
   -  `#3009 <https://github.com/h2oai/sparkling-water/issues/3009>`__ - Remove Support for Spark 2.2
   -  `#3003 <https://github.com/h2oai/sparkling-water/issues/3003>`__ - Update Number of Parameters in GBM MOJO Test
   -  `#2939 <https://github.com/h2oai/sparkling-water/issues/2939>`__ - Upgrade Sparkling Water Snapshot Version to 3.38.0.1-1-SNAPSHOT

-  Bug

   -  `#3000 <https://github.com/h2oai/sparkling-water/issues/3000>`__ - Fix Time Conversion Tests in Python API

v3.36.1.5-1 (2022-09-16)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.5-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.5-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.5-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.5-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.5-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.5-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.5-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.5-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.5-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.5-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.5-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.5-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.36.1.5-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.36.1.5-1-3.3/index.html>`__

-  Improvement

   -  `#3014 <https://github.com/h2oai/sparkling-water/issues/3014>`__ - Upgrade to H2O 3.36.1.5

-  Engineering Story

   -  `#3004 <https://github.com/h2oai/sparkling-water/issues/3004>`__ - Use Dedicated Credentials for Accessing S3
   -  `#2940 <https://github.com/h2oai/sparkling-water/issues/2940>`__ - Refactor ChicagoCrimeApp Example

-  Bug

   -  `#3002 <https://github.com/h2oai/sparkling-water/issues/3002>`__ - Frame Metadata Retrieval Downloads Unnecessary Imformation

-  Docs

   -  `#2975 <https://github.com/h2oai/sparkling-water/issues/2975>`__ - Change DRF tutorial to be on par with h2o-3
   -  `#2976 <https://github.com/h2oai/sparkling-water/issues/2976>`__ - Change KMeans tutorial to be on par with h2o-3
   -  `#2973 <https://github.com/h2oai/sparkling-water/issues/2973>`__ - Change DeepLearning tutorial to be on par with h2o-3

v3.36.1.4-1 (2022-08-04)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.4-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.4-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.4-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.4-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.4-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.4-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.4-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.4-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.4-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.36.1.4-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.36.1.4-1-3.3/index.html>`__

-  Improvement

   -  `#2999 <https://github.com/h2oai/sparkling-water/issues/2999>`__ - Upgrade to H2O 3.36.1.4

-  Docs

   -  `#2995 <https://github.com/h2oai/sparkling-water/issues/2995>`__ - Dedicated Jenkins Worker Profile for K8s tests
   -  `#2996 <https://github.com/h2oai/sparkling-water/issues/2996>`__ - Remove False Statement from Sparkling Water Documentation
   -  `#2994 <https://github.com/h2oai/sparkling-water/issues/2994>`__ - Improve Tutorial for Working with Binary Models
   -  `#2991 <https://github.com/h2oai/sparkling-water/issues/2991>`__ - Document Saving MOJO Models to Local File System

-  Engineering Story

   -  `#2993 <https://github.com/h2oai/sparkling-water/issues/2993>`__ - Update Spark in Docker Images to 3.2.2
   -  `#2992 <https://github.com/h2oai/sparkling-water/issues/2992>`__ - Migrate Jenkins CI under Account Dedicated to OSS

v3.36.1.3-1 (2022-07-11)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.3-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.3-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.3-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.3-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.3-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.3-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.3-1-3.2/index.html>`__
   - for Spark 3.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.36.1.3-1-3.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.3/3.36.1.3-1-3.3/index.html>`__

-  Improvement

   -  `#2989 <https://github.com/h2oai/sparkling-water/issues/2989>`__ - Upgrade to H2O 3.36.1.3
   -  `#2978 <https://github.com/h2oai/sparkling-water/issues/2978>`__ - Increase the number of builds kept in Jenkin's build history
   -  `#3273 <https://github.com/h2oai/sparkling-water/issues/3273>`__ - Rewrite and Improve K8s Tests 

-  Engineering Story

   -  `#2990 <https://github.com/h2oai/sparkling-water/issues/2990>`__ - Fix Docker Image Publishing to DockerHub
   -  `#2983 <https://github.com/h2oai/sparkling-water/issues/2983>`__ - Fix Building of RSparkling Docker Images

-  Bug

   -  `#2988 <https://github.com/h2oai/sparkling-water/issues/2988>`__ - Fix Failing Test on External Backend

-  New Feature

   -  `#2985 <https://github.com/h2oai/sparkling-water/issues/2985>`__ - Add Support for Spark 3.3

-  Docs

   -  `#2986 <https://github.com/h2oai/sparkling-water/issues/2986>`__ - Invalid Python Code Examples

v3.36.1.2-1 (2022-05-30)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.2-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.2-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.2-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.2-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.2-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.2-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.2-1-3.2/index.html>`__

-  Bug

   -  `#2984 <https://github.com/h2oai/sparkling-water/issues/2984>`__ - Pysparkling with DAI mojo producing same contributions for all rows
   -  `#2971 <https://github.com/h2oai/sparkling-water/issues/2971>`__ - H2OPipelineMOJOModel Reports Deprecation Warning for Every Line of Code
   -  `#2972 <https://github.com/h2oai/sparkling-water/issues/2972>`__ - Code Generation of R and Python Configuration Classes Should Consider Overloaded Methods

-  Improvement

   -  `#2981 <https://github.com/h2oai/sparkling-water/issues/2981>`__ - Upgrade H2O to 3.36.1.2
   -  `#2982 <https://github.com/h2oai/sparkling-water/issues/2982>`__ - Upgrade MOJO runtime to 2.7.8

-  Engineering Story

   -  `#2979 <https://github.com/h2oai/sparkling-water/issues/2979>`__ - Remove PySpark Integration Test
   -  `#2977 <https://github.com/h2oai/sparkling-water/issues/2977>`__ - Fix Failing R Tests

v3.36.1.1-1 (2022-04-20)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.1-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.1.1-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.1.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.1.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.1.1-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.1-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.1.1-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.1-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.1.1-1-3.2/index.html>`__

-  Improvement

   -  `#2969 <https://github.com/h2oai/sparkling-water/issues/2969>`__ - Upgrade H2O to 3.36.1.1
   -  `#2948 <https://github.com/h2oai/sparkling-water/issues/2948>`__ - Peformance improvement: do constant check & row count in one iteration

-  Docs

   -  `#2970 <https://github.com/h2oai/sparkling-water/issues/2970>`__ - Change GAM tutorial to be on par with h2o-3
   -  `#2967 <https://github.com/h2oai/sparkling-water/issues/2967>`__ - Add GLM tutorial and expose coefficients
   -  `#2917 <https://github.com/h2oai/sparkling-water/issues/2917>`__ - Dockument Ability to Override Mojo Runtime lib in SW

-  Engineering Story

   -  `#2968 <https://github.com/h2oai/sparkling-water/issues/2968>`__ - Upgrade Scala on Builds for Spark 3.0 and 3.1 to 2.12.15
   -  `#2966 <https://github.com/h2oai/sparkling-water/issues/2966>`__ - Add spline_orders to Tests Covering Parameter Propagation to H2OGAMMOJOModel
   -  `#2963 <https://github.com/h2oai/sparkling-water/issues/2963>`__ - Fix Failing AutoML Test
   -  `#2964 <https://github.com/h2oai/sparkling-water/issues/2964>`__ - Update Spark in Docker Images to 3.1.3

-  New Feature

   -  `#2965 <https://github.com/h2oai/sparkling-water/issues/2965>`__ - Add Ability to Specify Number of Cores with Automatic External Backend on K8s 
   -  `#4572 <https://github.com/h2oai/sparkling-water/issues/4572>`__ - Add H2O Stacked Ensembles to Algo API

v3.36.0.4-1 (2022-04-01)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.0.4-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.0.4-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.0.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.0.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.0.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.0.4-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.0.4-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.0.4-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.0.4-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.0.4-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.0.4-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/3.36.0.4-1-3.2/index.html>`__

-  Bug

   -  `#2961 <https://github.com/h2oai/sparkling-water/issues/2961>`__ - Fix Binary Model Cleaning in H2OAutoML

-  Engineering Story

   -  `#2962 <https://github.com/h2oai/sparkling-water/issues/2962>`__ - Upgrade H2O to 3.36.0.4
   -  `#2957 <https://github.com/h2oai/sparkling-water/issues/2957>`__ - Initialize Conda in Release Pipeline
   -  `#2956 <https://github.com/h2oai/sparkling-water/issues/2956>`__ - Give More Memory to Integration Tests
   -  `#2955 <https://github.com/h2oai/sparkling-water/issues/2955>`__ - Remove Sparkling Water P4J Gateway

-  Improvement

   -  `#2921 <https://github.com/h2oai/sparkling-water/issues/2921>`__ - Introduce a warning during the serialization of MOJO model

v3.36.0.3-1 (2022-02-18)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/rel-3.36-release-fix/3.36.0.3-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/rel-3.36-release-fix/3.36.0.3-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/rel-3.36-release-fix/3.36.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/rel-3.36-release-fix/3.36.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/rel-3.36-release-fix/3.36.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/rel-3.36-release-fix/3.36.0.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/rel-3.36-release-fix/3.36.0.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/rel-3.36-release-fix/3.36.0.3-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/rel-3.36-release-fix/3.36.0.3-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/rel-3.36-release-fix/3.36.0.3-1-3.1/index.html>`__
   - for Spark 3.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/rel-3.36-release-fix/3.36.0.3-1-3.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.2/rel-3.36-release-fix/3.36.0.3-1-3.2/index.html>`__

-  Improvement

   -  `#2953 <https://github.com/h2oai/sparkling-water/issues/2953>`__ - Upgrade to H2O 3.36.0.3
   -  `#2952 <https://github.com/h2oai/sparkling-water/issues/2952>`__ - Deprecate namedMojoOutputColumns flag
   -  `#2950 <https://github.com/h2oai/sparkling-water/issues/2950>`__ - Make io.fabric8.kubernetes-client just a complileOnly dependency to minimize size of uber jar
   -  `#2946 <https://github.com/h2oai/sparkling-water/issues/2946>`__ - Expose predict_contributions (SHAP values) for H2OMOJOPipelineModel
   -  `#3285 <https://github.com/h2oai/sparkling-water/issues/3285>`__ - Add Support for Spark 3.2
   -  `#3275 <https://github.com/h2oai/sparkling-water/issues/3275>`__ - Support Java Serialization of  NullableDataFrameParams on H2OMOJOModel

-  Engineering Story

   -  `#2954 <https://github.com/h2oai/sparkling-water/issues/2954>`__ - Update Repository Key In Spark R Docker Files

v3.36.0.2-1 (2022-01-27)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.0.2-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.0.2-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.0.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.0.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.0.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.0.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.0.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.0.2-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.0.2-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.0.2-1-3.1/index.html>`__

-  Improvement

   -  `#2949 <https://github.com/h2oai/sparkling-water/issues/2949>`__ - Upgrade to H2O 3.36.0.2
   -  `#2941 <https://github.com/h2oai/sparkling-water/issues/2941>`__ - Make unwrapMojoModel() Independent on Spark Runtime
   -  `#2902 <https://github.com/h2oai/sparkling-water/issues/2902>`__ - Display Model After Its training Phase on stdout

-  Docs

   -  `#2945 <https://github.com/h2oai/sparkling-water/issues/2945>`__ - Add Comment to Documentation about Contributions Support only in Binomial and Regression Models

-  New Feature

   -  `#2928 <https://github.com/h2oai/sparkling-water/issues/2928>`__ - Expose "cv_scoring_history",     "reproducibility_information_table" on H2OMOJOModel

v3.36.0.1-1 (2022-01-06)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.0.1-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.36.0.1-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.0.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.36.0.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.0.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.36.0.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.0.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.36.0.1-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.0.1-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.36.0.1-1-3.1/index.html>`__

-  Improvement

   -  `#2942 <https://github.com/h2oai/sparkling-water/issues/2942>`__ - Change Domain Levels to "True" and "False" for Columns Originating in BooleanType
   -  `#2938 <https://github.com/h2oai/sparkling-water/issues/2938>`__ - Upgrade to H2O 3.36.0.1
   -  `#2904 <https://github.com/h2oai/sparkling-water/issues/2904>`__ - Log Progress about Trained models to stout
   -  `#2901 <https://github.com/h2oai/sparkling-water/issues/2901>`__ - Display Warnings Coming from ModelBuilders on stdout
   -  `#3274 <https://github.com/h2oai/sparkling-water/issues/3274>`__ - Rewrite H2OWord2Vec to Inherit from H2OFeatureEstimator
   -  `#3267 <https://github.com/h2oai/sparkling-water/issues/3267>`__ - Upgrade Sparkling Water Snapshot Version to 3.36.0.1-1-SNAPSHOT

-  Bug

   -  `#2937 <https://github.com/h2oai/sparkling-water/issues/2937>`__ - ChicagoCrimeApp example not working
   -  `#2912 <https://github.com/h2oai/sparkling-water/issues/2912>`__ - Target column (boolean) is treated as numeric, makes classification become regression

-  Engineering Story

   -  `#2936 <https://github.com/h2oai/sparkling-water/issues/2936>`__ - Fix Databricks Smoke Tests 
   -  `#2919 <https://github.com/h2oai/sparkling-water/issues/2919>`__ - Snyk Security Vulnerability Scanning Integration
   -  `#3183 <https://github.com/h2oai/sparkling-water/issues/3183>`__ - Remove Deprecated Parameter `withDetailedPredictionCol` from MOJOSettings

-  Docs

   -  `#2932 <https://github.com/h2oai/sparkling-water/issues/2932>`__ - Migrate H2ORuleFit tutorial from H2O documentation to SW

-  New Feature

   -  `#2929 <https://github.com/h2oai/sparkling-water/issues/2929>`__ - Expose "start_time",   "end_time",     "run_time",     "default_threshold" on H2OMOJOModel
   -  `#2906 <https://github.com/h2oai/sparkling-water/issues/2906>`__ - Expose Fields of Model Output on H2OMOJOModel Classes as Getters

v3.34.0.8-1 (2022-01-14)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.8-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.8-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.8-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.8-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.8-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.8-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.8-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.8-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.8-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.8-1-3.1/index.html>`__

-  Improvement

   -  `#2944 <https://github.com/h2oai/sparkling-water/issues/2944>`__ - Upgrade to H2O 3.34.0.8

-  Bug

   -  `#2935 <https://github.com/h2oai/sparkling-water/issues/2935>`__ - Google Storage import test not working

v3.34.0.7-1 (2021-12-22)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.7-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.7-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.7-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.7-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.7-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.7-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.7-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.7-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.7-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.7-1-3.1/index.html>`__

-  Engineering Story

   -  `#2933 <https://github.com/h2oai/sparkling-water/issues/2933>`__ - Move Removal of Items from Namespace org.apache.spark.h2o to 3.38
   -  `#2934 <https://github.com/h2oai/sparkling-water/issues/2934>`__ - Move Removal of Certain Deep Learning Parameters from 3.36 to 3.38
   -  `#2930 <https://github.com/h2oai/sparkling-water/issues/2930>`__ - Remove pypandoc Version Fix
   -  `#2925 <https://github.com/h2oai/sparkling-water/issues/2925>`__ - Increase Timeout for SW CI Pipelines to 10h

-  Improvement

   -  `#2931 <https://github.com/h2oai/sparkling-water/issues/2931>`__ - Upgrade to H2O 3.34.0.7

v3.34.0.6-1 (2021-12-17)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.6-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.6-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.6-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.6-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.6-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.6-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.6-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.6-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.6-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.6-1-3.1/index.html>`__

-  Improvement

   -  `#2926 <https://github.com/h2oai/sparkling-water/issues/2926>`__ - Upgrade to H2O 3.34.0.6
   -  `#2922 <https://github.com/h2oai/sparkling-water/issues/2922>`__ - Upgrade to H2O 3.34.0.5
   -  `#2924 <https://github.com/h2oai/sparkling-water/issues/2924>`__ - Add instance of structured streaming into sparkling water examples

-  Engineering Story

   -  `#2927 <https://github.com/h2oai/sparkling-water/issues/2927>`__ - Use pypandoc 1.16.4 during Execution of Tests
   -  `#2916 <https://github.com/h2oai/sparkling-water/issues/2916>`__ - Add Roadmap for Q4-2021/Q1-2022 to README.rst

-  Docs

   -  `#2918 <https://github.com/h2oai/sparkling-water/issues/2918>`__ - Remove Invalid Parameters from DAI MOJO Documentation
   -  `#3227 <https://github.com/h2oai/sparkling-water/issues/3227>`__ - Fix and Update Tutorial for GCP Dataproc

v3.34.0.4-1 (2021-11-19)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.4-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.4-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.4-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.4-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.4-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.4-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.4-1-3.1/index.html>`__

-  Improvement

   -  `#2914 <https://github.com/h2oai/sparkling-water/issues/2914>`__ - Upgrade to H2O 3.34.0.4
   -  `#2911 <https://github.com/h2oai/sparkling-water/issues/2911>`__ - Deprecate Apache Spark 2.2
   -  `#2909 <https://github.com/h2oai/sparkling-water/issues/2909>`__ - Add Missing Scala  Setters for 'spark.ext.h2o.extra.cluster.nodes' Property
   -  `#2908 <https://github.com/h2oai/sparkling-water/issues/2908>`__ - Upgrade MOJO runtime to 2.7.5
   -  `#2907 <https://github.com/h2oai/sparkling-water/issues/2907>`__ - InternalBackend Should Set IP Address Explicitly to H2O Node
   -  `#2905 <https://github.com/h2oai/sparkling-water/issues/2905>`__ - Improve Exception when AutoML Does Not Return Any Model after Its Training Phase

-  Bug

   -  `#2903 <https://github.com/h2oai/sparkling-water/issues/2903>`__ - Sparkling water compiled with Scala 2.12.10 doesn't work running on Scala 2.12.13+
   -  `#3286 <https://github.com/h2oai/sparkling-water/issues/3286>`__ - Make H2OMOJOModel.load Independent on Scala Version

-  Engineering Story

   -  `#3276 <https://github.com/h2oai/sparkling-water/issues/3276>`__ - Activate the MOJOModel offset tests (and maybe improve those?)
   -  `#3277 <https://github.com/h2oai/sparkling-water/issues/3277>`__ - Add More Benchmarks for conversion from Dataframe to H2OFrame
   -  `#3278 <https://github.com/h2oai/sparkling-water/issues/3278>`__ - Remove anaconda Package from Testing Image

v3.34.0.3-1 (2021-10-08)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.3-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.3-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.3-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.3-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.3-1-3.1/index.html>`__

-  Engineering Story

   -  `#3279 <https://github.com/h2oai/sparkling-water/issues/3279>`__ - Upgrade SW Version to 3.34.0.3-1-SNAPSHOT
   -  `#3282 <https://github.com/h2oai/sparkling-water/issues/3282>`__ - Fix Tests to Consider More Stacked Ensemble Models in AutoML Leaderboard
   -  `#3263 <https://github.com/h2oai/sparkling-water/issues/3263>`__ - Enable Publishing of api-generation Project
   -  `#3264 <https://github.com/h2oai/sparkling-water/issues/3264>`__ - Change K8s Base Image for Spark 3.0, 3.1 to openjdk:11-jre-slim-buster
   -  `#3247 <https://github.com/h2oai/sparkling-water/issues/3247>`__ - Migrate SW Automated Tests to CDH 6.3

-  Improvement

   -  `#3280 <https://github.com/h2oai/sparkling-water/issues/3280>`__ - Upgrade to H2O 3.34.0.3
   -  `#3261 <https://github.com/h2oai/sparkling-water/issues/3261>`__ - Deprecate autoencoder Parameter on H2ODeepLearning

-  Bug

   -  `#3283 <https://github.com/h2oai/sparkling-water/issues/3283>`__ - Improve Zip Archive Check in Pysparkling Initializer

-  New Feature

   -  `#3284 <https://github.com/h2oai/sparkling-water/issues/3284>`__ - Make Maximum Size of Requests and Responses on Flow UI Proxy Configurable
   -  `#3262 <https://github.com/h2oai/sparkling-water/issues/3262>`__ - Add Support for Python 3.7, 3.8

v3.34.0.1-1 (2021-09-16)
------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.1-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.34.0.1-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.34.0.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.34.0.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.34.0.1-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.1-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.34.0.1-1-3.1/index.html>`__

-  Engineering Story

   -  `#3265 <https://github.com/h2oai/sparkling-water/issues/3265>`__ - Fix Deletion of K8s Images in Release Pipeline
   -  `#3266 <https://github.com/h2oai/sparkling-water/issues/3266>`__ - Change K8s Base Image for Spark 2.4 to openjdk:8-jdk-slim-buster
   -  `#3237 <https://github.com/h2oai/sparkling-water/issues/3237>`__ - Remove Python Dependency on Colorama
   -  `#3760 <https://github.com/h2oai/sparkling-water/issues/3760>`__ - Remove deprecated setClientExtraProperties, setNodeExtraProperties, clientExtraProperties, nodeExtraProperties and related spark options
   -  `#3762 <https://github.com/h2oai/sparkling-water/issues/3762>`__ - Remove deprecated setClientBasePort, setNodeBasePort, clientBasePort, nodeBasePort and related Spark configuration
   -  `#3764 <https://github.com/h2oai/sparkling-water/issues/3764>`__ - Remove Deprecated spark.ext.h2o.client.flow.dir Option
   -  `#3767 <https://github.com/h2oai/sparkling-water/issues/3767>`__ - Remove deprecated setH2OClientLogDir, setH2ONodeLogDir, h2oClientLogDir, h2oNodeLogDir and related spark options

-  Improvement

   -  `#3268 <https://github.com/h2oai/sparkling-water/issues/3268>`__ - Upgrade to H2O 3.34.0.1
   -  `#3269 <https://github.com/h2oai/sparkling-water/issues/3269>`__ - Update AutoML Tests to Consider 3 StackEnsemble Models in Leaderboard
   -  `#3270 <https://github.com/h2oai/sparkling-water/issues/3270>`__ - Remove Support for Spark 2.1
   -  `#3252 <https://github.com/h2oai/sparkling-water/issues/3252>`__ - Remove Cross-validation-related Parameters from AutoEncoder 
   -  `#3225 <https://github.com/h2oai/sparkling-water/issues/3225>`__ - Delete Binary Models after MOJO Download
   -  `#3114 <https://github.com/h2oai/sparkling-water/issues/3114>`__ - Remove Deprecated Parameter `distribution` on H2OGLM
   -  `#3109 <https://github.com/h2oai/sparkling-water/issues/3109>`__ - Remove Deprecated  Parameter `weightCol` on H2OKmeans
   -  `#3878 <https://github.com/h2oai/sparkling-water/issues/3878>`__ - Remove deprecated mapperXmx getter an setter in favor of externalH2OMemory
   -  `#3773 <https://github.com/h2oai/sparkling-water/issues/3773>`__ - Remove deprecated setH2OClientLogLevel, setH2ONodeLogLevel, h2oClientLogLevel, h2oNodeLogLevel and related spark configurations
   -  `#3734 <https://github.com/h2oai/sparkling-water/issues/3734>`__ - Remove deprecated setClientIcedDir, setNodeIcedDir, clientIcedDir and nodeIcedDir and related spark option

-  New Feature

   -  `#3241 <https://github.com/h2oai/sparkling-water/issues/3241>`__ - Expose Cross Validation MOJO Models on H2OMOJOModel in Python
   -  `#3242 <https://github.com/h2oai/sparkling-water/issues/3242>`__ - Expose Cross Validation MOJO Models on H2OMOJOModel in Scala
   -  `#3243 <https://github.com/h2oai/sparkling-water/issues/3243>`__ - Expose Model Metrics as Objects on H2OMOJOModel in R API
   -  `#3244 <https://github.com/h2oai/sparkling-water/issues/3244>`__ - Expose Model Metrics as Objects on H2OMOJOModel in Python API
   -  `#3246 <https://github.com/h2oai/sparkling-water/issues/3246>`__ - Expose Model Metrics as Objects on H2OMOJOModel in Scala API
   -  `#3249 <https://github.com/h2oai/sparkling-water/issues/3249>`__ - Expose "cross_validation_metrics_summary" on H2OMOJOModel
   -  `#3229 <https://github.com/h2oai/sparkling-water/issues/3229>`__ - Expose AutoEncoder as SW Estimator
   -  `#3124 <https://github.com/h2oai/sparkling-water/issues/3124>`__ - Add H2O RuleFit to Algo API
   -  `#3545 <https://github.com/h2oai/sparkling-water/issues/3545>`__ - Expose PCA as SW Feature Estimator
   -  `#3546 <https://github.com/h2oai/sparkling-water/issues/3546>`__ - Add H2O GLRM to Algo API

-  Docs

   -  `#3245 <https://github.com/h2oai/sparkling-water/issues/3245>`__ - Generate Documentation for All Possible Metrics Classes on H2OMOJOModel

v3.32.1.7-1 (2021-09-08)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.7-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.7-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.7-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.7-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.7-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.7-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.7-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.7-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.7-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.7-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.7-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.7-1-3.1/index.html>`__

-  Improvement

   -  `#3271 <https://github.com/h2oai/sparkling-water/issues/3271>`__ - Change Error Caused by Setting MOJO Model Parameters to Warning 
   -  `#3272 <https://github.com/h2oai/sparkling-water/issues/3272>`__ - Upgrade to H2O 3.32.1.7

-  Docs

   -  `#3250 <https://github.com/h2oai/sparkling-water/issues/3250>`__ - Document Conversion Functions for Pysparkling
   -  `#3251 <https://github.com/h2oai/sparkling-water/issues/3251>`__ - Mention Workaround for SPARK-21945 in SW Documentation

v3.32.1.6-1 (2021-08-20)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.6-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.6-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.6-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.6-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.6-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.6-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.6-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.6-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.6-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.6-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.6-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.6-1-3.1/index.html>`__

-  Improvement

   -  `#3254 <https://github.com/h2oai/sparkling-water/issues/3254>`__ - Upgrade to H2O 3.32.1.6

-  Bug

   -  `#3256 <https://github.com/h2oai/sparkling-water/issues/3256>`__ - Fix Version Check in sparkling-env.sh Script
   -  `#3257 <https://github.com/h2oai/sparkling-water/issues/3257>`__ - Algorithms Supporting Cross-validation Must Remove Fold Column from the List of Features

-  Engineering Story

  -  `#3253 <https://github.com/h2oai/sparkling-water/issues/3253>`__ - Fix booklet build for Spark 2.4

-  New Feature

   -  `#3258 <https://github.com/h2oai/sparkling-water/issues/3258>`__ - Add RMSLE and MAE to model metric maps

v3.32.1.5-1 (2021-08-06)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.5-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.5-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.5-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.5-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.5-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.5-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.5-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.5-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.5-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.5-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.5-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.5-1-3.1/index.html>`__

-  New Feature

   -  `#3259 <https://github.com/h2oai/sparkling-water/issues/3259>`__ - Add 'mean_per_class_error' to model trainings map
   -  `#3230 <https://github.com/h2oai/sparkling-water/issues/3230>`__ - Expose H2O-3 Mojo Model on H2OMOJOModel in Scala

-  Improvement

   -  `#3260 <https://github.com/h2oai/sparkling-water/issues/3260>`__ - Upgrade to H2O 3.32.1.5

-  Bug

   -  `#3231 <https://github.com/h2oai/sparkling-water/issues/3231>`__ - SW K8s External Backend Won't Start If Number of Nodes is Greater than 2
   -  `#3232 <https://github.com/h2oai/sparkling-water/issues/3232>`__ - Conversion Method asH2OFrame Throws Exception When an Input Contains a Column Named "na" or "null" 
   -  `#3238 <https://github.com/h2oai/sparkling-water/issues/3238>`__ - Fix interactionConstraints on H2OXGBoostMOJOModel in Python API
   -  `#3239 <https://github.com/h2oai/sparkling-water/issues/3239>`__ - Fix getMonotoneConstraints() on H2OGBM and H2OXGBoost MOJO model.

-  Docs

   -  `#3233 <https://github.com/h2oai/sparkling-water/issues/3233>`__ - Fix Link in Overivew of Examples

v3.32.1.4-1 (2021-07-15)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.4-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.4-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.4-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.4-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.4-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.4-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.4-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.4-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.4-1-3.1/index.html>`__

-  Bug

   -  `#3234 <https://github.com/h2oai/sparkling-water/issues/3234>`__ - Fix Building of RSparkling Docker Images

-  Engineering Story

   -  `#3235 <https://github.com/h2oai/sparkling-water/issues/3235>`__ - Upgrade to H2O 3.32.1.4
   -  `#3236 <https://github.com/h2oai/sparkling-water/issues/3236>`__ - Upgrade Spark in Testing Docker Image to 3.0.3
   -  `#3220 <https://github.com/h2oai/sparkling-water/issues/3220>`__ - Get AutoML Python Tests Alligned with PUBDEV-8175
   -  `#3223 <https://github.com/h2oai/sparkling-water/issues/3223>`__ - Upgrade Spark in Testing Docker Image to 3.1.2 and 2.4.8

-  Docs

   -  `#3222 <https://github.com/h2oai/sparkling-water/issues/3222>`__ - Add example of spark.ext.h2o.flow.extra.http.headers 
   -  `#3224 <https://github.com/h2oai/sparkling-water/issues/3224>`__ - Fix CoxPH example for Scala and Python

v3.32.1.3-1 (2021-05-27)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.3-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.3-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.3-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.3-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.3-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.3-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.3-1-3.1/index.html>`__

-  Improvement

   -  `#3226 <https://github.com/h2oai/sparkling-water/issues/3226>`__ - Upgrade to H2O 3.32.1.3

-  Engineering Story

   -  `#3210 <https://github.com/h2oai/sparkling-water/issues/3210>`__ - Fix Deployment of Testing Infrastructure for K8s Tests

-  New Feature

   -  `#3211 <https://github.com/h2oai/sparkling-water/issues/3211>`__ - Expose all H2OMOJOModels from AutoML Leaderboard
   -  `#3212 <https://github.com/h2oai/sparkling-water/issues/3212>`__ - Expose Scoring History and Variable Importances on H2OMOJOModel

v3.32.1.2-1 (2021-05-04)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.2-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.2-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.2-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.2-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.2-1-3.0/index.html>`__
   - for Spark 3.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.2-1-3.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.1/3.32.1.2-1-3.1/index.html>`__

-  Engineering Story

   -  `#3213 <https://github.com/h2oai/sparkling-water/issues/3213>`__ - Upgrade dbplyr in SW Testing Docker Image
   -  `#3215 <https://github.com/h2oai/sparkling-water/issues/3215>`__ - Upgrade "setuptools" during the build of testing docker image

-  Improvement

   -  `#3216 <https://github.com/h2oai/sparkling-water/issues/3216>`__ - Upgrade to H2O 3.32.1.2
   -  `#3218 <https://github.com/h2oai/sparkling-water/issues/3218>`__ - FinalizeFrame should log information about Frame 

-  New Feature

   -  `#3217 <https://github.com/h2oai/sparkling-water/issues/3217>`__ - Expose Blending Frame on H2OAutoML
   -  `#3200 <https://github.com/h2oai/sparkling-water/issues/3200>`__ - Introduce Configuration Property for Setting CA Certificates in Pysparkling
   -  `#3201 <https://github.com/h2oai/sparkling-water/issues/3201>`__ - Add ability to use old method for number of instances recognized during launch (for IBM SC)
   -  `#3206 <https://github.com/h2oai/sparkling-water/issues/3206>`__ - Expose Leaderboard Frame (setLeaderboardDataFrame()) for AutoML
   -  `#3193 <https://github.com/h2oai/sparkling-water/issues/3193>`__ - Add Support for Spark 3.1

-  Bug

   -  `#3219 <https://github.com/h2oai/sparkling-water/issues/3219>`__ - Delete Train and Validation Frame after MOJO Model is Downloaded inside H2OAutoML.fit()
   -  `#3202 <https://github.com/h2oai/sparkling-water/issues/3202>`__ - Fix Memory Leak of Frames in H2OAutoml
   -  `#3205 <https://github.com/h2oai/sparkling-water/issues/3205>`__ - Target Encoder Throws Exception on Empty List of Input Columns

-  Docs

   -  `#3203 <https://github.com/h2oai/sparkling-water/issues/3203>`__ - Fix Tutorial for H2OGAM
   -  `#3204 <https://github.com/h2oai/sparkling-water/issues/3204>`__ - Add Tutorial for H2ODeepLearning

v3.32.1.1-1 (2021-03-30)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.1-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.1.1-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.1-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.1.1-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.1.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.1.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.1.1-1-3.0/index.html>`__

-  Improvement

   -  `#3207 <https://github.com/h2oai/sparkling-water/issues/3207>`__ - Upgrade to H2O 3.32.1.1
   -  `#3209 <https://github.com/h2oai/sparkling-water/issues/3209>`__ - Reflect Changes on GAM According to PUBDEV-7860
   -  `#3131 <https://github.com/h2oai/sparkling-water/issues/3131>`__ - Extend H2O Client Deprecation to 3.36
   -  `#3108 <https://github.com/h2oai/sparkling-water/issues/3108>`__ - Remove Deprecation of `getTrainingParams` on H2OMOJOModel

-  Engineering Story

   -  `#3208 <https://github.com/h2oai/sparkling-water/issues/3208>`__ - Extend Deprecation of withDetailedPredictionCol to 3.36

-  New Feature

   -  `#3198 <https://github.com/h2oai/sparkling-water/issues/3198>`__ - Extend Target Encoder to Multinomial Problems
   -  `#3185 <https://github.com/h2oai/sparkling-water/issues/3185>`__ - Expose Interactions on Target Encoder
   -  `#3179 <https://github.com/h2oai/sparkling-water/issues/3179>`__ - H2OMOJOPipelineMOJOModel can Produce Predictions of Various Types
   -  `#3169 <https://github.com/h2oai/sparkling-water/issues/3169>`__ - Scoring Package for Scala
   -  `#3170 <https://github.com/h2oai/sparkling-water/issues/3170>`__ - Python Scoring Package
   -  `#3128 <https://github.com/h2oai/sparkling-water/issues/3128>`__ - Extend Target Encoder for Regression Problems
   -  `#3115 <https://github.com/h2oai/sparkling-water/issues/3115>`__ - Add H2O CoxPH to Algo API

-  Bug

   -  `#3182 <https://github.com/h2oai/sparkling-water/issues/3182>`__ - GLM Model Trained via AutoML Throws Exception when Contributions Enabled

-  Docs

   -  `#3188 <https://github.com/h2oai/sparkling-water/issues/3188>`__ - Add licensing information to docs
   -  `#3164 <https://github.com/h2oai/sparkling-water/issues/3164>`__ - Mention Scoring Packages in Sparkling Water Documentation 

v3.32.0.5-1 (2021-03-18)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.5-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.5-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.5-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.5-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.5-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.5-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.5-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.5-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.5-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.5-1-3.0/index.html>`__

-  Improvement

   -  `#3190 <https://github.com/h2oai/sparkling-water/issues/3190>`__ - Upgrade to H2O 3.32.0.5

-  New Feature

   -  `#3191 <https://github.com/h2oai/sparkling-water/issues/3191>`__ - Disable SSL Certificate Verification in Python Client and Spark Instances Separately

-  Bug

   -  `#3192 <https://github.com/h2oai/sparkling-water/issues/3192>`__ - The getGridModelsMetrics() and getGridModelsParams() Methods Do Not Name Columns Correctly
   -  `#3195 <https://github.com/h2oai/sparkling-water/issues/3195>`__ - Fix Handling of Flow UI SSL Configuration

-  Engineering Story

   -  `#3194 <https://github.com/h2oai/sparkling-water/issues/3194>`__ - Update Spark in Docker Images to 3.0.2
   -  `#3180 <https://github.com/h2oai/sparkling-water/issues/3180>`__ - Enable Beta Constraints Tests On H2OGAM and H2OGLM

-  Docs

   -  `#3196 <https://github.com/h2oai/sparkling-water/issues/3196>`__ - Update docs to reflect correct `ice` dir call for 3.30
   -  `#3181 <https://github.com/h2oai/sparkling-water/issues/3181>`__ - Fix Imports in Documentation Sample for Pipeline MOJO

v3.32.0.4-1 (2021-02-02)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.4-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.4-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.4-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.4-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.4-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.4-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.4-1-3.0/index.html>`__

-  Docs

   -  `#3186 <https://github.com/h2oai/sparkling-water/issues/3186>`__ - Upgrade Links in readme.md to Documentation for Spark 3.0
   -  `#3187 <https://github.com/h2oai/sparkling-water/issues/3187>`__ - Remove Documentation Badge From Redme.md
   -  `#3161 <https://github.com/h2oai/sparkling-water/issues/3161>`__ - Document Properties for running SW on EMR 5.32

-  Improvement

   -  `#3189 <https://github.com/h2oai/sparkling-water/issues/3189>`__ - Upgrade to H2O 3.32.0.4

-  Engineering Story

   -  `#3172 <https://github.com/h2oai/sparkling-water/issues/3172>`__ - Fix Flaky Test in AnomalyPredictionTestSuite 
   -  `#3178 <https://github.com/h2oai/sparkling-water/issues/3178>`__ - Stop Publishing 32bit Artifacts to Conda Repository
   -  `#3165 <https://github.com/h2oai/sparkling-water/issues/3165>`__ - Increase Limit of K8s Tests for Automatic External Backend

-  Bug

   -  `#3174 <https://github.com/h2oai/sparkling-water/issues/3174>`__ - Fix TargetEncoder MOJO for Distributed Environment
   -  `#3176 <https://github.com/h2oai/sparkling-water/issues/3176>`__ - Fix TargetEncoder for Usage in Python Pipeline
   -  `#3177 <https://github.com/h2oai/sparkling-water/issues/3177>`__ - Delete Train and Validation H2O Frame after Training a Model

v3.32.0.3-1 (2020-12-30)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.3-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.3-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.3-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.3-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.3-1-3.0/index.html>`__

-  Improvement

   -  `#3166 <https://github.com/h2oai/sparkling-water/issues/3166>`__ - Upgrade to H2O 3.32.0.3

-  Engineering Story

   -  `#3167 <https://github.com/h2oai/sparkling-water/issues/3167>`__ - Set Seed in AnomalyPredictionTestSuite
   -  `#3168 <https://github.com/h2oai/sparkling-water/issues/3168>`__ - Fix Python Isolation Forest Test after H2O Changes
   -  `#3160 <https://github.com/h2oai/sparkling-water/issues/3160>`__ - Temporarily Disable Beta Constraints Tests
   -  `#3151 <https://github.com/h2oai/sparkling-water/issues/3151>`__ - K8s Tests Should Transform Datasets in a Distributed Way 
   -  `#3154 <https://github.com/h2oai/sparkling-water/issues/3154>`__ - Add Branch Name to Nightly Artefact on DockerHub
   -  `#3155 <https://github.com/h2oai/sparkling-water/issues/3155>`__ - Proper Removal of Sparkling Water Images from Local Docker Registry
   -  `#3146 <https://github.com/h2oai/sparkling-water/issues/3146>`__ - Rename Driver Pods to Fix K8s Tests in Client Mode
   -  `#3148 <https://github.com/h2oai/sparkling-water/issues/3148>`__ - Enable Generation of Dependency License Report as CSV
   -  `#3118 <https://github.com/h2oai/sparkling-water/issues/3118>`__ - Fix Deployment of Kubernetes Tests on Jenkins

-  Bug

   -  `#3157 <https://github.com/h2oai/sparkling-water/issues/3157>`__ - Tried using port 54321 for Flow proxy, but port was already occupied
   -  `#3158 <https://github.com/h2oai/sparkling-water/issues/3158>`__ - Fix Propagation of randomLink and randomFamily to MOJOModel Properties
   -  `#3159 <https://github.com/h2oai/sparkling-water/issues/3159>`__ - ClassSamplingFactors Parameter Throws Exception During Deserialization
   -  `#3162 <https://github.com/h2oai/sparkling-water/issues/3162>`__ - Try to Lock Cloud Multiple Times
   -  `#3152 <https://github.com/h2oai/sparkling-water/issues/3152>`__ - Fix the Flow link for DBC (Azure (latest Runtime))
   -  `#3145 <https://github.com/h2oai/sparkling-water/issues/3145>`__ - Loading of Pipeline Containing SW Stage Throws NPE

-  Docs

   -  `#3153 <https://github.com/h2oai/sparkling-water/issues/3153>`__ - Fix K8s Examples in Sparkling Water Documentation

-  New Feature

   -  `#3149 <https://github.com/h2oai/sparkling-water/issues/3149>`__ - Keep node-specific API open despite K8S API shutdown

v3.32.0.2-1 (2020-11-19)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.2-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.2-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.2-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.2-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.2-1-3.0/index.html>`__

-  Improvement

   -  `#3150 <https://github.com/h2oai/sparkling-water/issues/3150>`__ - Upgrade MOJO runtime to 2.5.3
   -  `#3139 <https://github.com/h2oai/sparkling-water/issues/3139>`__ - Deprecate Apache Spark 2.1
   -  `#3140 <https://github.com/h2oai/sparkling-water/issues/3140>`__ - Upgrade to H2O 3.32.0.2
   -  `#3130 <https://github.com/h2oai/sparkling-water/issues/3130>`__ - Remove xmxMapper from Examples in Documentation
   -  `#3125 <https://github.com/h2oai/sparkling-water/issues/3125>`__ - Proper Locking of H2O Frames during Conversion from Spark Data Frames

-  New Feature

   -  `#3142 <https://github.com/h2oai/sparkling-water/issues/3142>`__ - Expose Interaction Constraints on H2OXGBoost

-  Engineering Story

   -  `#3144 <https://github.com/h2oai/sparkling-water/issues/3144>`__ - Fix Publishing of Nightly Build Images to DockerHub
   -  `#3133 <https://github.com/h2oai/sparkling-water/issues/3133>`__ - Show Stack Trace of Exceptions in Failed Tests
   -  `#3134 <https://github.com/h2oai/sparkling-water/issues/3134>`__ - Run Databricks Automated Tests on ML Runtime Versions
   -  `#3135 <https://github.com/h2oai/sparkling-water/issues/3135>`__ - Replace  IcedHashMapWrapper with New guessType Method On PreviewParseWriter
   -  `#3126 <https://github.com/h2oai/sparkling-water/issues/3126>`__ - Enable to Run Python Tests with  SW Runtime Individually

-  Bug

   -  `#3136 <https://github.com/h2oai/sparkling-water/issues/3136>`__ - asH2OFrame Could Fail on ArrayIndexOutOfBoundsException
   -  `#3138 <https://github.com/h2oai/sparkling-water/issues/3138>`__ - Fix Monotone Constraints on GBM and XGBoost MOJO Model
   -  `#3132 <https://github.com/h2oai/sparkling-water/issues/3132>`__ - Fails to Convert Categorical Columns on Big Dataset and Identity Column
   -  `#3127 <https://github.com/h2oai/sparkling-water/issues/3127>`__ - Fix Publishing of SW Booklet
   -  `#3120 <https://github.com/h2oai/sparkling-water/issues/3120>`__ - Fix HamOrSpam Python Integration Test
   -  `#3099 <https://github.com/h2oai/sparkling-water/issues/3099>`__ - Make Sparkling Water Runnable on Databricks ML Distributions

-  Docs

   -  `#3129 <https://github.com/h2oai/sparkling-water/issues/3129>`__ - Update Sparkling Water MOJO Deployment Documentation

v3.32.0.1-2 (2020-10-15)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.1-2-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.32.0.1-2-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.1-2-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.32.0.1-2-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.1-2-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.32.0.1-2-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.1-2-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.32.0.1-2-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.1-2-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.32.0.1-2-3.0/index.html>`__

-  Improvement

   -  `#3122 <https://github.com/h2oai/sparkling-water/issues/3122>`__ - Move Ping Messages to Debug Logging Level
   -  `#3116 <https://github.com/h2oai/sparkling-water/issues/3116>`__ - Upgrade to H2O 3.32.0.1
   -  `#3103 <https://github.com/h2oai/sparkling-water/issues/3103>`__ - Remove "max_hit_ratio_k" from the List of Deprecated Parameters 
   -  `#3092 <https://github.com/h2oai/sparkling-water/issues/3092>`__ - Deprecate 'trainingParameters' Method on H2OMOJOModel
   -  `#3094 <https://github.com/h2oai/sparkling-water/issues/3094>`__ - Deprecate 'weightCol' Parameter on H2OKmeans
   -  `#3095 <https://github.com/h2oai/sparkling-water/issues/3095>`__ - Deprecate 'distribution' Parameter on H2OGLM
   -  `#3088 <https://github.com/h2oai/sparkling-water/issues/3088>`__ - Limit Generated Parameters Only to parameters in xxxParameteV3.fields
   -  `#3089 <https://github.com/h2oai/sparkling-water/issues/3089>`__ - Upgrade to a Docker Image with Spark 2.4.7 and 3.0.1
   -  `#3085 <https://github.com/h2oai/sparkling-water/issues/3085>`__ - Remove Irrelevant Parameters from Kmeans API
   -  `#3082 <https://github.com/h2oai/sparkling-water/issues/3082>`__ - Clean up w2v tokenizer and expose minTokenLength and pattern to provide same features as H2O tokenize method
   -  `#3068 <https://github.com/h2oai/sparkling-water/issues/3068>`__ - Automatically generate LaTex configuration from Scala code
   -  `#3061 <https://github.com/h2oai/sparkling-water/issues/3061>`__ - Automatically generate R configuration from Scala code
   -  `#3059 <https://github.com/h2oai/sparkling-water/issues/3059>`__ - Automatically generate the configuration table in documentation
   -  `#3040 <https://github.com/h2oai/sparkling-water/issues/3040>`__ - Update booklet to the state so it is valid on our master branch
   -  `#3873 <https://github.com/h2oai/sparkling-water/issues/3873>`__ - Delete H2OFrames Produced by Algorithm Parameters

-  Bug

   -  `#3123 <https://github.com/h2oai/sparkling-water/issues/3123>`__ - org.apache.spark.h2o.H2OConf Shouldn't Override Settings from Command Line
   -  `#3112 <https://github.com/h2oai/sparkling-water/issues/3112>`__ - Newly Introduced Parameter 'preprocessing' Broke SW API Generation
   -  `#3105 <https://github.com/h2oai/sparkling-water/issues/3105>`__ - Add missing ' in the migration guide
   -  `#3106 <https://github.com/h2oai/sparkling-water/issues/3106>`__ - asH2OFrame Method Could Fail on a String Column Having More Than 10 Million Distinct Values
   -  `#3107 <https://github.com/h2oai/sparkling-water/issues/3107>`__ - The Method `getAlgo()` on H2OGridSearch Supports only a Subset of Algorithms
   -  `#3100 <https://github.com/h2oai/sparkling-water/issues/3100>`__ - Add logic of FrameUtils.guessParserSetup to Sparkling Water
   -  `#3097 <https://github.com/h2oai/sparkling-water/issues/3097>`__ - Missing Import of H2OBinaryModel in Python Classification and Regression Classes
   -  `#3093 <https://github.com/h2oai/sparkling-water/issues/3093>`__ - Use `family` Parameter on H2OGLM, H2OGAM for Determining a Need to Convert the Label Column to Categoricals
   -  `#3084 <https://github.com/h2oai/sparkling-water/issues/3084>`__ - Fix parameter generation in doc
   -  `#3083 <https://github.com/h2oai/sparkling-water/issues/3083>`__ - Kubernetes tests should clean up the environment in case of an error
   -  `#3079 <https://github.com/h2oai/sparkling-water/issues/3079>`__ - NullableDataFrameParam Should Be Persistable
   -  `#3064 <https://github.com/h2oai/sparkling-water/issues/3064>`__ - Missing mappings for  'negativebinomial' and 'fractionalbinomial' in ProblemType.distributionToProblemType
   -  `#3882 <https://github.com/h2oai/sparkling-water/issues/3882>`__ - Throw explicit exception in case hyper parameter does not exist

-  New Feature

   -  `#3117 <https://github.com/h2oai/sparkling-water/issues/3117>`__ - Expose Feature Types on H2OPipelineMOJOModel and H2OMOJOModel
   -  `#3096 <https://github.com/h2oai/sparkling-water/issues/3096>`__ - Generate Algorithm-specific Python MOJO Classes
   -  `#3076 <https://github.com/h2oai/sparkling-water/issues/3076>`__ - Generate Algorithm-specific MOJO Scala Classes
   -  `#3072 <https://github.com/h2oai/sparkling-water/issues/3072>`__ - Add Isolation Forest to GridSearch
   -  `#3075 <https://github.com/h2oai/sparkling-water/issues/3075>`__ - Add H2O Isolation Forest to Algo API
   -  `#3069 <https://github.com/h2oai/sparkling-water/issues/3069>`__ - Add renameCol method to asH2OFrame Scala API
   -  `#3052 <https://github.com/h2oai/sparkling-water/issues/3052>`__ - Add H2O GAM to Algo API
   -  `#3030 <https://github.com/h2oai/sparkling-water/issues/3030>`__ - Expose Reconstructed Columns on DimReduction Predictions
   -  `#3029 <https://github.com/h2oai/sparkling-water/issues/3029>`__ - Expose Reconstruction Mean Squared Error on AutoEncoder Prediction
   -  `#3880 <https://github.com/h2oai/sparkling-water/issues/3880>`__ - Expose Stage Results/Probabilities on MOJO Detailed Prediction
   -  `#3865 <https://github.com/h2oai/sparkling-water/issues/3865>`__ - Expose H2OBinaryModel in Sparkling Water ( without methods so far)
   -  `#3879 <https://github.com/h2oai/sparkling-water/issues/3879>`__ - Expose beta_constraints on GLM
   -  `#3841 <https://github.com/h2oai/sparkling-water/issues/3841>`__ - Expose calibration_frame on GBM, DRF, XGBoost
   -  `#3844 <https://github.com/h2oai/sparkling-water/issues/3844>`__ - Expose 'random_columns' on GLM
   -  `#3847 <https://github.com/h2oai/sparkling-water/issues/3847>`__ - Expose interaction_pairs on GLM

-  Docs

   -  `#3113 <https://github.com/h2oai/sparkling-water/issues/3113>`__ - Add Comments to the Documentation Indicating Whether a Parameter is Exposed on MOJO or Not
   -  `#3101 <https://github.com/h2oai/sparkling-water/issues/3101>`__ - Update Documentation with Usage of Algorithm-specific MOJO Classes

-  Engineering Story

   -  `#3876 <https://github.com/h2oai/sparkling-water/issues/3876>`__ - Fix intermittent error during stopping kubernetes tests

v3.30.1.3-1 (2020-10-05)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.1.3-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.1.3-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.1.3-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.1.3-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.1.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.1.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.1.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.1.3-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.1.3-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.1.3-1-3.0/index.html>`__

-  Improvement

   -  `#3119 <https://github.com/h2oai/sparkling-water/issues/3119>`__ - Upgrade to H2O 3.30.1.3

-  Bug

   -  `#3110 <https://github.com/h2oai/sparkling-water/issues/3110>`__ - Parallel MOJO Scoring Throws  IllegalThreadStateException

v3.30.1.2-1 (2020-09-08)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.1.2-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.1.2-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.1.2-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.1.2-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.1.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.1.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.1.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.1.2-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.1.2-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.1.2-1-3.0/index.html>`__

-  Bug

   -  `#3091 <https://github.com/h2oai/sparkling-water/issues/3091>`__ - H2OMOJOModel.load Method Throws Exception
   -  `#3080 <https://github.com/h2oai/sparkling-water/issues/3080>`__ - Fix Propagation of Monotonous Constraints

-  Improvement

   -  `#3086 <https://github.com/h2oai/sparkling-water/issues/3086>`__ - Upgrade to H2O 3.30.1.2
   -  `#3078 <https://github.com/h2oai/sparkling-water/issues/3078>`__ - Upgrade MOJO runtime to 2.4.8

-  Docs

   -  `#3087 <https://github.com/h2oai/sparkling-water/issues/3087>`__ - Improve Documentation for XGBoost Memory Requirements
   -  `#3077 <https://github.com/h2oai/sparkling-water/issues/3077>`__ - Make Documentation More Descriptive about Extraction of pipeline.mojo from mojo.zip

v3.30.1.1-1 (2020-08-12)
------------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.1.1-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.1.1-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.1.1-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.1.1-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.1.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.1.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.1.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.1.1-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.1.1-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.1.1-1-3.0/index.html>`__

-  Improvement

   -  `#3070 <https://github.com/h2oai/sparkling-water/issues/3070>`__ - Enable 'detailed_prediction' Column for MOJO Predictions by Default
   -  `#3046 <https://github.com/h2oai/sparkling-water/issues/3046>`__ - Upgrade H2O 3.30.1.1

-  Bug

   -  `#3060 <https://github.com/h2oai/sparkling-water/issues/3060>`__ - Put sparkVersion into resulting gradle.properties
   -  `#3057 <https://github.com/h2oai/sparkling-water/issues/3057>`__ - Doc: Multinode Xgboost is no longer experimental in AutoML
   -  `#3058 <https://github.com/h2oai/sparkling-water/issues/3058>`__ - Fix typos in documentation
   -  `#3050 <https://github.com/h2oai/sparkling-water/issues/3050>`__ - Doc: spark.ext.h2o.cloud.representative needs to point to leader node
   -  `#3045 <https://github.com/h2oai/sparkling-water/issues/3045>`__ - Deprecate removed XGBoost options

-  Epic

   -  `#3037 <https://github.com/h2oai/sparkling-water/issues/3037>`__ - Update booklet to the state so it is valid on our release branch

v3.30.0.7-1 (2020-07-24)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.7-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.7-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.7-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.7-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.7-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.7-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.7-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.7-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.0.7-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.0.7-1-3.0/index.html>`__

-  Bug
        
   -  `#3862 <https://github.com/h2oai/sparkling-water/issues/3862>`__ - Fix timeout on long running Rest API commands through Proxy
   -  `#3861 <https://github.com/h2oai/sparkling-water/issues/3861>`__ - Some tests in ml package are not being run
   -  `#3883 <https://github.com/h2oai/sparkling-water/issues/3883>`__ - R tests do not fail in gradle when there is failed test
   -  `#3036 <https://github.com/h2oai/sparkling-water/issues/3036>`__ - Missing getWithLeafNodeAssignments() Methods on MOJOModelBase In Python &amp; R
   -  `#3041 <https://github.com/h2oai/sparkling-water/issues/3041>`__ - Double Usage of Parenthesis in H2OMOJOBase.py
   -  `#3043 <https://github.com/h2oai/sparkling-water/issues/3043>`__ - Store the scalaBaseVersion into resulting gradle.properties file
                
-  New Feature
        
   -  `#3885 <https://github.com/h2oai/sparkling-water/issues/3885>`__ - Update H2O to 3.30.0.7
                
-  Improvement
        
   -  `#3710 <https://github.com/h2oai/sparkling-water/issues/3710>`__ - DBC Smoke tests
   -  `#3869 <https://github.com/h2oai/sparkling-water/issues/3869>`__ - Enable leaf node assignment for H2OMOJOModel
   -  `#3881 <https://github.com/h2oai/sparkling-water/issues/3881>`__ - Documentation should mention how to run examples with Spark/Sparkling Shell
   -  `#3034 <https://github.com/h2oai/sparkling-water/issues/3034>`__ - Copy Sparkling Water booklet from H2O-3 repo to Sparkling Water
   -  `#3038 <https://github.com/h2oai/sparkling-water/issues/3038>`__ - Expose option used for waiting before the clouding starts in internal backend
                
-  Engineering Story
        
   -  `#3863 <https://github.com/h2oai/sparkling-water/issues/3863>`__ - Fix build after hive changes on the H2O side
                
-  Docs
        
   -  `#3864 <https://github.com/h2oai/sparkling-water/issues/3864>`__ - Flip Sparkling Water site when released
                
    
v3.30.0.6-1 (2020-07-03)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.6-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.6-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.6-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.6-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.6-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.6-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.6-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.6-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.0.6-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.0.6-1-3.0/index.html>`__

-  Bug
        
   -  `#3980 <https://github.com/h2oai/sparkling-water/issues/3980>`__ - Flow UI Scala Repl: use paste mode to interpret commands passed through Flow UI
   -  `#5578 <https://github.com/h2oai/sparkling-water/issues/5578>`__ - Fix misleading error message from incompatible Java version
   -  `#3822 <https://github.com/h2oai/sparkling-water/issues/3822>`__ - Intermittent failure of ai.h2o.sparkling.backend.exceptions.RestApiCommunicationException at ScalaInterpreterServletTestSuite.scala:28
   -  `#3875 <https://github.com/h2oai/sparkling-water/issues/3875>`__ - Fix MOJO Model Predictions on Dataframes with ArrayType or Vector
   -  `#3874 <https://github.com/h2oai/sparkling-water/issues/3874>`__ - Fix mojo test -&gt; H2O added a new parameter and therefore number of parameters does not match now
   -  `#3870 <https://github.com/h2oai/sparkling-water/issues/3870>`__ - Fix Terraform issue with matching multiple VPCs
                
-  New Feature
        
   -  `#3834 <https://github.com/h2oai/sparkling-water/issues/3834>`__ - Create Sparkling Py4j Getaway
                
-  Improvement
        
   -  `#3872 <https://github.com/h2oai/sparkling-water/issues/3872>`__ - Upgrade H2O to 3.30.0.6
                
-  Engineering Story
        
   -  `#3877 <https://github.com/h2oai/sparkling-water/issues/3877>`__ - Fix intermittent HamOrSpam failure on AutoML
                
                            
v3.30.0.5-1 (2020-06-22)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.5-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.5-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.5-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.5-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.5-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.5-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.5-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.5-1-2.4/index.html>`__
   - for Spark 3.0: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.0.5-1-3.0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-3.0/3.30.0.5-1-3.0/index.html>`__

-  Bug
        
   -  `#3835 <https://github.com/h2oai/sparkling-water/issues/3835>`__ - Fix org.apache.hadoop.fs.FsUrlConnection cannot be cast to java.net.HttpURLConnection
   -  `#3831 <https://github.com/h2oai/sparkling-water/issues/3831>`__ - H2O Flow Proxy is not stopped as part of hc.stop() call
   -  `#3828 <https://github.com/h2oai/sparkling-water/issues/3828>`__ - Ensure that endpoints on Spark driver respect authentication options
   -  `#3826 <https://github.com/h2oai/sparkling-water/issues/3826>`__ - JsonSyntaxException when using setNfolds() on algorithm
   -  `#3824 <https://github.com/h2oai/sparkling-water/issues/3824>`__ - Flow proxy is broken when https is used
   -  `#3851 <https://github.com/h2oai/sparkling-water/issues/3851>`__ - Ensure we do not skipped available ports
   -  `#3850 <https://github.com/h2oai/sparkling-water/issues/3850>`__ - Improve check for version ( do not call external stop in case of internal backend)
   -  `#3849 <https://github.com/h2oai/sparkling-water/issues/3849>`__ - Unit tests fail on Spark 3.0 -&gt; randomSplit gives different result on Spark 3.0 and Spark 2.4 and lower
   -  `#3848 <https://github.com/h2oai/sparkling-water/issues/3848>`__ - HashingTF uses different hashing function since Spark 3. Use the old one in tests
                
-  Improvement
        
   -  `#3809 <https://github.com/h2oai/sparkling-water/issues/3809>`__ - Ensure that all requests to backend cluster goes via leader node
   -  `#3840 <https://github.com/h2oai/sparkling-water/issues/3840>`__ - Exclude Content of site/.doctrees from SW Distribution Archive
   -  `#3839 <https://github.com/h2oai/sparkling-water/issues/3839>`__ - Update mojo pipeline doc
   -  `#3838 <https://github.com/h2oai/sparkling-water/issues/3838>`__ - Move ml related tutorials to ML sub-page in our doc
   -  `#3837 <https://github.com/h2oai/sparkling-water/issues/3837>`__ - Document output of DAI mojo better
   -  `#3832 <https://github.com/h2oai/sparkling-water/issues/3832>`__ - Ensure that call /3/Shutdown handles H2OContext stop in case of Sparkling Water ( via Flow Proxy)
   -  `#3823 <https://github.com/h2oai/sparkling-water/issues/3823>`__ - Failed H2O Job should Report Exception and StackTrace
   -  `#3821 <https://github.com/h2oai/sparkling-water/issues/3821>`__ - Use leader node from the beginning of Rest API communication 
   -  `#3860 <https://github.com/h2oai/sparkling-water/issues/3860>`__ - Replace &quot;External H2O Node&quot; with just &quot;H2O Node&quot; as the code is now used in both backends
   -  `#3856 <https://github.com/h2oai/sparkling-water/issues/3856>`__ - Uprade shadowjar plugin to 6.0.0 ( fixes deprecation warnings)
   -  `#3853 <https://github.com/h2oai/sparkling-water/issues/3853>`__ - Add support for spark 3.0
   -  `#3852 <https://github.com/h2oai/sparkling-water/issues/3852>`__ - Upgrade H2O to 3.30.0.5
                
-  Engineering Story
        
   -  `#3748 <https://github.com/h2oai/sparkling-water/issues/3748>`__ - ScalaInt, DataFrames, H2oFrames and RDDS endpoints must be handled on Spark driver side as we require both Spark and h2o features
   -  `#3803 <https://github.com/h2oai/sparkling-water/issues/3803>`__ - Enable to Run Benchmarks from Local PC by Passing VPC and Subnet
   -  `#3830 <https://github.com/h2oai/sparkling-water/issues/3830>`__ - Upgrade to Spark 2.4.6
   -  `#3829 <https://github.com/h2oai/sparkling-water/issues/3829>`__ - Upgrade Gradle to 6.5
   -  `#3846 <https://github.com/h2oai/sparkling-water/issues/3846>`__ - Update spotless to 4.4.0
   -  `#3845 <https://github.com/h2oai/sparkling-water/issues/3845>`__ - Update release plugin to 2.8.1
                
                            
v3.30.0.4-1 (2020-06-04)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.4-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.4-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.4-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.4-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.4-1-2.4/index.html>`__

-  Bug
        
   -  `#3777 <https://github.com/h2oai/sparkling-water/issues/3777>`__ - Missing LogUtil class on external h2o backend
   -  `#3817 <https://github.com/h2oai/sparkling-water/issues/3817>`__ - The .getAlgo() Method of Pysparkling H2OGridSearch Throws Exception 
   -  `#3816 <https://github.com/h2oai/sparkling-water/issues/3816>`__ - Update GridSearch Documentation
   -  `#3804 <https://github.com/h2oai/sparkling-water/issues/3804>`__ - java.lang.IllegalArgumentException: requirement failed: The auto-closable resource can&#39;t be null!
                
-  Improvement
        
   -  `#5428 <https://github.com/h2oai/sparkling-water/issues/5428>`__ - Structure Contributions in the &#39;detailed_prediction&#39; Column as MapType
   -  `#3784 <https://github.com/h2oai/sparkling-water/issues/3784>`__ - Warn user of upcomming change in grid search in 3.32
   -  `#3781 <https://github.com/h2oai/sparkling-water/issues/3781>`__ - Document hive support in non-kerberized environments
   -  `#3780 <https://github.com/h2oai/sparkling-water/issues/3780>`__ - Rename(Deprecate) setHiveSupportEnabled to setKerberizedHadoopEnabled or similar equivalent 
   -  `#3778 <https://github.com/h2oai/sparkling-water/issues/3778>`__ - Deprecate GridSearch Parameters which Are Exposed also on Algorithms 
   -  `#3812 <https://github.com/h2oai/sparkling-water/issues/3812>`__ - Treat sphinx warnings as errors as they usually mean doc is broken
   -  `#3811 <https://github.com/h2oai/sparkling-water/issues/3811>`__ - Upgrade H2O to 3.30.0.4
   -  `#3810 <https://github.com/h2oai/sparkling-water/issues/3810>`__ - Switch right join implementation to use H2O
                
                                                                                                                                                                                                                                                                                                    
v3.30.0.3-1 (2020-05-14)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.3-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.3-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.3-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.3-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.3-1-2.4/index.html>`__

-  Bug
        
   -  `#4024 <https://github.com/h2oai/sparkling-water/issues/4024>`__ - SW Runtime is complaining about missing SPARK_HOME during version check
   -  `#5521 <https://github.com/h2oai/sparkling-water/issues/5521>`__ - Sparkling water fails to detect newer version of colorama
   -  `#3508 <https://github.com/h2oai/sparkling-water/issues/3508>`__ -  java.lang.Long cannot be cast to org.apache.spark.sql.Row from PySparkling
   -  `#3528 <https://github.com/h2oai/sparkling-water/issues/3528>`__ - asH2OFrame does not work on dataset with primitive values
   -  `#3720 <https://github.com/h2oai/sparkling-water/issues/3720>`__ - Nightly builds fail on SW version check
   -  `#3740 <https://github.com/h2oai/sparkling-water/issues/3740>`__ - Fix doc warninigs on hive site
   -  `#3738 <https://github.com/h2oai/sparkling-water/issues/3738>`__ - Fix documentation for download logs from DBC cluster
   -  `#3736 <https://github.com/h2oai/sparkling-water/issues/3736>`__ - Update Plan Contains HostNames instead of IP Addresses
                
-  Improvement
        
   -  `#3527 <https://github.com/h2oai/sparkling-water/issues/3527>`__ - Deprecate JavaH2OContext
   -  `#3726 <https://github.com/h2oai/sparkling-water/issues/3726>`__ - Document withDetailedPrediction on mojo deployment page
   -  `#3721 <https://github.com/h2oai/sparkling-water/issues/3721>`__ - Ensure H2OContext can be created in PySparkling without numpy installed
   -  `#3754 <https://github.com/h2oai/sparkling-water/issues/3754>`__ - deprecate spark.read.h2o and spark.write.h2o to be consistent with python api
   -  `#3739 <https://github.com/h2oai/sparkling-water/issues/3739>`__ - Upgrade to H2O 3.30.0.3
                
-  Engineering Story
        
   -  `#3742 <https://github.com/h2oai/sparkling-water/issues/3742>`__ - Remove Usages of Deprecated MojoPipelineReaderBackendFactory
                
                            
v3.30.0.2-1 (2020-05-04)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.2-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.2-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.2-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.2-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.2-1-2.4/index.html>`__

-  Bug
        
   -  `#3508 <https://github.com/h2oai/sparkling-water/issues/3508>`__ -  java.lang.Long cannot be cast to org.apache.spark.sql.Row from PySparkling
   -  `#3675 <https://github.com/h2oai/sparkling-water/issues/3675>`__ - Fix class not found org.spark_project.jetty.util.thread.ThreadPool error
   -  `#3711 <https://github.com/h2oai/sparkling-water/issues/3711>`__ - Fix link to jira in README
   -  `#3708 <https://github.com/h2oai/sparkling-water/issues/3708>`__ - The AWS java sdk s3 in SW throws the exception: java.lang.IllegalStateException: Socket not created by this factory. Have tried with spark 2.4 version and sparkling water versions -3.28.1.2-1-2.4 and -3.30.0.1-1-2.4.
   -  `#3707 <https://github.com/h2oai/sparkling-water/issues/3707>`__ - Add numpy to Python Kubernetes Image
   -  `#3704 <https://github.com/h2oai/sparkling-water/issues/3704>`__ - Shadow scala-compat
   -  `#3702 <https://github.com/h2oai/sparkling-water/issues/3702>`__ - Don&#39;t do version check in case user is using databricks-connect
   -  `#3701 <https://github.com/h2oai/sparkling-water/issues/3701>`__ - getFeaturesCols in python returns scala obj
   -  `#3699 <https://github.com/h2oai/sparkling-water/issues/3699>`__ - Context Path is Erased From Rest Calls 
   -  `#3695 <https://github.com/h2oai/sparkling-water/issues/3695>`__ - Context Path Must be Also Considered on H2O Worker Nodes
                
-  New Feature
        
   -  `#3700 <https://github.com/h2oai/sparkling-water/issues/3700>`__ - Expose spark.ext.h2o.allow_insecure_xgboost parameter
                
-  Improvement
        
   -  `#3579 <https://github.com/h2oai/sparkling-water/issues/3579>`__ - Introduce method asSparkFrame on H2OContext.scala and deprecate asDataFrame
   -  `#3706 <https://github.com/h2oai/sparkling-water/issues/3706>`__ - Update description of spark.ext.h2o.external.cluster.size in SW Documentation
   -  `#3697 <https://github.com/h2oai/sparkling-water/issues/3697>`__ - Deprecate setH2OClientLogLevel and setH2ONodeLogLevel methods
   -  `#3729 <https://github.com/h2oai/sparkling-water/issues/3729>`__ - Distribute Mojos via SparkFiles to Avoid Maximum Array Size Limit
   -  `#3728 <https://github.com/h2oai/sparkling-water/issues/3728>`__ - Upgrade to H2O 3.30.0.2
   -  `#3726 <https://github.com/h2oai/sparkling-water/issues/3726>`__ - Document withDetailedPrediction on mojo deployment page
                
-  Engineering Story
        
   -  `#3690 <https://github.com/h2oai/sparkling-water/issues/3690>`__ - Replace Expected Types with Enumeration
   -  `#3679 <https://github.com/h2oai/sparkling-water/issues/3679>`__ - Switch test infra to aws
   -  `#3694 <https://github.com/h2oai/sparkling-water/issues/3694>`__ - Document How to Import Hive Data in Kerberized Environment
                
                            
v3.30.0.1-1 (2020-04-06)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.1-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.30.0.1-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.1-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.30.0.1-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.30.0.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.30.0.1-1-2.4/index.html>`__

-  Bug
        
   -  `#3553 <https://github.com/h2oai/sparkling-water/issues/3553>`__ - Start H2OContext on python side if the user didn&#39;t explicitly ask for it
   -  `#3595 <https://github.com/h2oai/sparkling-water/issues/3595>`__ - java.lang.UnsupportedOperationException: JsonObject on testGetLeaderboardWithVariableArgumens(hc, dataset)
   -  `#3590 <https://github.com/h2oai/sparkling-water/issues/3590>`__ - InternalH2OBackend Shouldn&#39;t Call setH2OCluster
   -  `#3637 <https://github.com/h2oai/sparkling-water/issues/3637>`__ - Update getOrCreate method after enabling rest api in py/r as well
   -  `#3663 <https://github.com/h2oai/sparkling-water/issues/3663>`__ - Fix compile of micro benchmarks
                
-  New Feature
        
   -  `#5381 <https://github.com/h2oai/sparkling-water/issues/5381>`__ - Switch PySparkling in external backend to client-less approach by default
   -  `#3645 <https://github.com/h2oai/sparkling-water/issues/3645>`__ - Introduce Update Plan Reflecting the Final Layout of H2O Chunks
                
-  Improvement
        
   -  `#4368 <https://github.com/h2oai/sparkling-water/issues/4368>`__ - Switch to scala formatter
   -  `#3313 <https://github.com/h2oai/sparkling-water/issues/3313>`__ - Change Spark DataFrame to H2OFrame Conversion to Implicitly Convert String Columns to Categoricals
   -  `#3349 <https://github.com/h2oai/sparkling-water/issues/3349>`__ - Switch PySparkling &amp; RSparkling in internal backend to client-less approach by default
   -  `#3348 <https://github.com/h2oai/sparkling-water/issues/3348>`__ - Remove deprecated r2stopping parameter on GBM and DRF
   -  `#3355 <https://github.com/h2oai/sparkling-water/issues/3355>`__ - Switch RSparkling in external backend to client-less approach by default
   -  `#3377 <https://github.com/h2oai/sparkling-water/issues/3377>`__ - Remove deprecated methods in RSparkling, from release 3.30 only instance methods should be used
   -  `#3393 <https://github.com/h2oai/sparkling-water/issues/3393>`__ - In case of rest api, train via rest API, not on the driver
   -  `#3408 <https://github.com/h2oai/sparkling-water/issues/3408>`__ - Remove deprecated nEstimators field and related methods on H2OXGBoost
   -  `#3410 <https://github.com/h2oai/sparkling-water/issues/3410>`__ - Remove deprecated methods in ExternalBackendConf.py
   -  `#3427 <https://github.com/h2oai/sparkling-water/issues/3427>`__ - Remove deprecated methods in InternalBackendConf.py
   -  `#3425 <https://github.com/h2oai/sparkling-water/issues/3425>`__ - Remove deprecated methods in SharedBackendConf.py
   -  `#3423 <https://github.com/h2oai/sparkling-water/issues/3423>`__ - Remove deprecated method setSparkVersionCheckEnable in SharedBackendConf.scala
   -  `#3530 <https://github.com/h2oai/sparkling-water/issues/3530>`__ - Remove kwargs argument from H2oContext.getOrCreate in python and deprecated verify_ssl_certificates arg handling
   -  `#3525 <https://github.com/h2oai/sparkling-water/issues/3525>`__ - Remove deprecated leaderboard method
   -  `#3517 <https://github.com/h2oai/sparkling-water/issues/3517>`__ - Remove deprecatd as_h2o_frame and as_spark_frame on H2OContext.py
   -  `#3536 <https://github.com/h2oai/sparkling-water/issues/3536>`__ - Remove deprecated download_h2o_logs method on H2OContext.py
   -  `#3534 <https://github.com/h2oai/sparkling-water/issues/3534>`__ - Remove deprecated get_conf method on H2OContext.py
   -  `#3533 <https://github.com/h2oai/sparkling-water/issues/3533>`__ - Simplify asH2OFrame in PySparkling
   -  `#3547 <https://github.com/h2oai/sparkling-water/issues/3547>`__ - Cleanup: Remove extra repl classes for different spark versions
   -  `#3568 <https://github.com/h2oai/sparkling-water/issues/3568>`__ - Remove exactLambdas param from H2OGLM
   -  `#3563 <https://github.com/h2oai/sparkling-water/issues/3563>`__ - Remove deprecated setClusterConfigFile from H2OConf
   -  `#3562 <https://github.com/h2oai/sparkling-water/issues/3562>`__ - Remove deprecated setClientPortBase from H2OConf
   -  `#3558 <https://github.com/h2oai/sparkling-water/issues/3558>`__ - Remove deprecated get_grid_models, get_grid_models_params and get_grid_models_metrics params from H2OGridSearch
   -  `#3577 <https://github.com/h2oai/sparkling-water/issues/3577>`__ - Remove deprecated initial_score_interval on H2OXGBoost
   -  `#3575 <https://github.com/h2oai/sparkling-water/issues/3575>`__ - Remove deprecated h2oNodeWebEnabled and associated setters
   -  `#3571 <https://github.com/h2oai/sparkling-water/issues/3571>`__ - Remove deprecated _score_interval on H2OXGBoost
   -  `#3588 <https://github.com/h2oai/sparkling-water/issues/3588>`__ - Remove deprecated learn_rate_annealing on H2OXGBoost
   -  `#3587 <https://github.com/h2oai/sparkling-water/issues/3587>`__ - Remove deprecated option to disable web on client node
   -  `#3582 <https://github.com/h2oai/sparkling-water/issues/3582>`__ - Improve and test getCurrentMetrics on H2OModel
   -  `#3593 <https://github.com/h2oai/sparkling-water/issues/3593>`__ - Remove REST API &amp; client h2ocontext, make rest api the default one
   -  `#3592 <https://github.com/h2oai/sparkling-water/issues/3592>`__ - Set H2O Cluster Time Zone only via REST
   -  `#3600 <https://github.com/h2oai/sparkling-water/issues/3600>`__ - Move api classes to ai.h2o.sparkling package
   -  `#3611 <https://github.com/h2oai/sparkling-water/issues/3611>`__ - Move classes from org.apache.spark.h2o.utils to ai.h2o.sparkling
   -  `#3610 <https://github.com/h2oai/sparkling-water/issues/3610>`__ - Deprecate MetricsSupport and make it possible to obtain training metrics on H2OMojoModel
   -  `#3608 <https://github.com/h2oai/sparkling-water/issues/3608>`__ - Expose only H2OFrame, hide remaining internal API
   -  `#3622 <https://github.com/h2oai/sparkling-water/issues/3622>`__ - Switch H2OFrameSupport methods to use rest api
   -  `#3621 <https://github.com/h2oai/sparkling-water/issues/3621>`__ - Remove unused classes &amp; move a few remaining classes to a ai.h2o.sparkling
   -  `#3620 <https://github.com/h2oai/sparkling-water/issues/3620>`__ - Remove NetworkBridge as the method isInetAddressOnNetwork is now public in H2O
   -  `#3619 <https://github.com/h2oai/sparkling-water/issues/3619>`__ - Remove and replace remaining reference in examples tests
   -  `#3618 <https://github.com/h2oai/sparkling-water/issues/3618>`__ - Reformat code up-to current standard everywhere except core to avoid formatting issues when cherry-picking
   -  `#3617 <https://github.com/h2oai/sparkling-water/issues/3617>`__ - Fix formatting in core ( the whole scala/java codebase now has consistent formatting)
   -  `#3625 <https://github.com/h2oai/sparkling-water/issues/3625>`__ - Remove standalone tests from codebase as we do not test against standalone cluster
   -  `#3643 <https://github.com/h2oai/sparkling-water/issues/3643>`__ - Remove and replace remaining reference in to H2O algos in SW doc
   -  `#3647 <https://github.com/h2oai/sparkling-water/issues/3647>`__ - Ignore warning report in pytest about converting bit number to string as it is on purpose
   -  `#3646 <https://github.com/h2oai/sparkling-water/issues/3646>`__ - Upgrade gradle python plugin to avoid gradle 6 deprecation warnings
   -  `#3655 <https://github.com/h2oai/sparkling-water/issues/3655>`__ - Deprecate JoinSupport in water.support package and make it part of ai.h2o.sparkling.H2OFrame
   -  `#3665 <https://github.com/h2oai/sparkling-water/issues/3665>`__ - Cleanup in tests -&gt; move to right ai.h2o.sparkling packages
   -  `#3664 <https://github.com/h2oai/sparkling-water/issues/3664>`__ - Add spotless check for ending new lines for most of the other files (the other files do not have better formattes now)
   -  `#3689 <https://github.com/h2oai/sparkling-water/issues/3689>`__ - Remove missleading comment in R&#39;s namespace file. 
   -  `#3688 <https://github.com/h2oai/sparkling-water/issues/3688>`__ - Remove subproject apps-streaming
   -  `#3684 <https://github.com/h2oai/sparkling-water/issues/3684>`__ - Upgrade H2O to 3.30.0.1
                
-  Engineering Story
        
   -  `#3641 <https://github.com/h2oai/sparkling-water/issues/3641>`__ - Add unzipped all headers csv to repo
   -  `#3640 <https://github.com/h2oai/sparkling-water/issues/3640>`__ - Ensure AirlinesDemo runs without the client
   -  `#3639 <https://github.com/h2oai/sparkling-water/issues/3639>`__ - Remove the zeppelin notebook from examples dir
   -  `#3638 <https://github.com/h2oai/sparkling-water/issues/3638>`__ - Move interpreter tests to ScalaCode handler where they belong
   -  `#3636 <https://github.com/h2oai/sparkling-water/issues/3636>`__ - Make HamOrSpam example use SW API
   -  `#3635 <https://github.com/h2oai/sparkling-water/issues/3635>`__ - Make Prostate example use SW API
   -  `#3634 <https://github.com/h2oai/sparkling-water/issues/3634>`__ - Make DeepLearning example use SW API
   -  `#3633 <https://github.com/h2oai/sparkling-water/issues/3633>`__ - Make ChicagoCrimeApp use SW Api
   -  `#3652 <https://github.com/h2oai/sparkling-water/issues/3652>`__ - Deprecate and Disable allStringColumnsToCategorical Option
   -  `#3644 <https://github.com/h2oai/sparkling-water/issues/3644>`__ - Fix deprecation warning about duplicate paths in because of overwriting scala-editor.css file in Sparkling Water
   -  `#3660 <https://github.com/h2oai/sparkling-water/issues/3660>`__ - Remove extra hdpVersion from the codebase
   -  `#3659 <https://github.com/h2oai/sparkling-water/issues/3659>`__ - Proposal: Speed up of integration tests by sharing the context
   -  `#3658 <https://github.com/h2oai/sparkling-water/issues/3658>`__ - Upgrade docker image version to 26
   -  `#3673 <https://github.com/h2oai/sparkling-water/issues/3673>`__ - Apply spotless formatting to gradle files
   -  `#3672 <https://github.com/h2oai/sparkling-water/issues/3672>`__ - Deprecate ModelSerializationSupport
   -  `#3670 <https://github.com/h2oai/sparkling-water/issues/3670>`__ - Remove test classes from package.scala in org.apache.spark.h2o._
   -  `#3683 <https://github.com/h2oai/sparkling-water/issues/3683>`__ - Upgrade gradle + sphinx plugin to latest versions
   -  `#3682 <https://github.com/h2oai/sparkling-water/issues/3682>`__ - Update python plugin to version 2.2.0 ( avoid gradle deprecation warnings)
                
                            
v3.28.1.3-1 (2020-04-06)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.1.3-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.1.3-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.1.3-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.1.3-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.1.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.1.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.1.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.1.3-1-2.4/index.html>`__

-  Bug
        
   -  `#3668 <https://github.com/h2oai/sparkling-water/issues/3668>`__ - bin/build-kubernetes-images.sh should get spark version from $SPARK_HOME directory 
   -  `#3667 <https://github.com/h2oai/sparkling-water/issues/3667>`__ - Get rid of numpy and pyspark dependency
   -  `#3666 <https://github.com/h2oai/sparkling-water/issues/3666>`__ - Fix initialization of Sparkling Water JAR in case we call import pysparkling and sc is not yet running
                
-  New Feature
        
   -  `#3650 <https://github.com/h2oai/sparkling-water/issues/3650>`__ - Enable H2O to Connect to Hive
                
-  Improvement
        
   -  `#3615 <https://github.com/h2oai/sparkling-water/issues/3615>`__ - Deprecate hex.ModelUtils.classify in favour of SW Algo API
   -  `#3613 <https://github.com/h2oai/sparkling-water/issues/3613>`__ - Deprecate DeepLearningSupport and GBMSupport in favor of SW Algo API
   -  `#3651 <https://github.com/h2oai/sparkling-water/issues/3651>`__ - Make SW Compatible with Older Versions of Steam
   -  `#3687 <https://github.com/h2oai/sparkling-water/issues/3687>`__ - Upgrade to H2O 3.28.1.3
                
-  Engineering Story
        
   -  `#3599 <https://github.com/h2oai/sparkling-water/issues/3599>`__ - Update Comments in ChunkServlet
                
-  Docs
        
   -  `#3648 <https://github.com/h2oai/sparkling-water/issues/3648>`__ - In `Using the MOJO Scoring Pipeline` section,  clarify that MOJO Scoring Pipelines are from Driverless AI license
                
    
v3.28.1.2-1 (2020-03-19)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.1.2-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.1.2-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.1.2-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.1.2-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.1.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.1.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.1.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.1.2-1-2.4/index.html>`__

-  Bug
        
   -  `#3573 <https://github.com/h2oai/sparkling-water/issues/3573>`__ - Fix Timezone Handling via Conversions to UTC
   -  `#3598 <https://github.com/h2oai/sparkling-water/issues/3598>`__ - Fix release path on s3
   -  `#3597 <https://github.com/h2oai/sparkling-water/issues/3597>`__ - asDataFrame() Conversion Function Throws Exception on Wide Datasets
   -  `#3596 <https://github.com/h2oai/sparkling-water/issues/3596>`__ - Fix Deployment of Artifacts to Maven Central
   -  `#3591 <https://github.com/h2oai/sparkling-water/issues/3591>`__ - Time shift occurring between spark and h2o frame
   -  `#3607 <https://github.com/h2oai/sparkling-water/issues/3607>`__ - ExternalBackend Converts DateType to Numeric
   -  `#3603 <https://github.com/h2oai/sparkling-water/issues/3603>`__ - H2O Transformers do not sanitize feature columns 
                
-  New Feature
        
   -  `#3594 <https://github.com/h2oai/sparkling-water/issues/3594>`__ - Propagate Timezone Settings from Spark to H2O
   -  `#3601 <https://github.com/h2oai/sparkling-water/issues/3601>`__ - Upgrade to H2O 3.28.1.2
                
-  Improvement
        
   -  `#3606 <https://github.com/h2oai/sparkling-water/issues/3606>`__ - Deprecate Implicit Switch to External Backend when H2OConf.setH2OCluster is Called
   -  `#3604 <https://github.com/h2oai/sparkling-water/issues/3604>`__ - Deprecate ignorePublicDNS option as in 3.30 it is no longer required
                
-  Engineering Story
        
   -  `#3585 <https://github.com/h2oai/sparkling-water/issues/3585>`__ - Add More Test Cases into Data Conversion Benchmarks
                
                            
v3.28.1.1-1 (2020-03-06)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.1.1-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.1.1-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.1.1-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.1.1-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.1.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.1.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.1.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.1.1-1-2.4/index.html>`__

-  Epic
        
   -  `#5369 <https://github.com/h2oai/sparkling-water/issues/5369>`__ - Replace External H2O writer &amp; reader by rest api
                
-  Bug
        
   -  `#4605 <https://github.com/h2oai/sparkling-water/issues/4605>`__ - Loophole in H2O authentication with Sparkling water
   -  `#3420 <https://github.com/h2oai/sparkling-water/issues/3420>`__ - In prediction which do classification, be more explicit about relations about class and probabilities
   -  `#3449 <https://github.com/h2oai/sparkling-water/issues/3449>`__ - Copy extension jar to jars folder in distribution archive
   -  `#3445 <https://github.com/h2oai/sparkling-water/issues/3445>`__ - Ensure credentials are pass to connection before we actually connect
   -  `#3464 <https://github.com/h2oai/sparkling-water/issues/3464>`__ - Improve ChicagoCrime test so it does not block in external backend
   -  `#3484 <https://github.com/h2oai/sparkling-water/issues/3484>`__ - Ensure citibike demo does not use TimeSplit so it does not block external backend
   -  `#3483 <https://github.com/h2oai/sparkling-water/issues/3483>`__ - Fix intermittent failures of &quot;splitFrameToTrainAndValidationFrames with ratio lower than 1.0&quot;
   -  `#3482 <https://github.com/h2oai/sparkling-water/issues/3482>`__ - Ignore failing &quot;splitFrameToTrainAndValidationFrames with ratio lower than 1.0&quot;
   -  `#3519 <https://github.com/h2oai/sparkling-water/issues/3519>`__ - Fix distribution artifact name
   -  `#3544 <https://github.com/h2oai/sparkling-water/issues/3544>`__ - Two notebooks in Databricks can&#39;t both connect to same H2O cluster
   -  `#3543 <https://github.com/h2oai/sparkling-water/issues/3543>`__ - Fix getter for autoFlowSsl in H2OConf.R
   -  `#3540 <https://github.com/h2oai/sparkling-water/issues/3540>`__ - Fix compile after removing code for external backend from H2O
   -  `#3538 <https://github.com/h2oai/sparkling-water/issues/3538>`__ - Fix wrong statement in migration guide -&gt; internal_security_conf is not enabled by default
   -  `#3555 <https://github.com/h2oai/sparkling-water/issues/3555>`__ - Fix typo in migration guide
   -  `#3554 <https://github.com/h2oai/sparkling-water/issues/3554>`__ - Benchmarks fail on  OperationAborted: A conflicting conditional operation is currently in progress against this resource
   -  `#3552 <https://github.com/h2oai/sparkling-water/issues/3552>`__ - Avoid repeated log messages
   -  `#3566 <https://github.com/h2oai/sparkling-water/issues/3566>`__ - Fix nightly build upload path
                
-  New Feature
        
   -  `#3368 <https://github.com/h2oai/sparkling-water/issues/3368>`__ - Read Chunks via REST API
   -  `#3381 <https://github.com/h2oai/sparkling-water/issues/3381>`__ - Be able to compile Sparkling Water with Scala 2.12
   -  `#3367 <https://github.com/h2oai/sparkling-water/issues/3367>`__ - Expose Individual Chunks via REST API
   -  `#3402 <https://github.com/h2oai/sparkling-water/issues/3402>`__ - Replace H2O_EXTENDED_JAR with H2O_DRIVER_JAR in all cases
   -  `#3415 <https://github.com/h2oai/sparkling-water/issues/3415>`__ - Write Individual Chunks via REST API
   -  `#3434 <https://github.com/h2oai/sparkling-water/issues/3434>`__ - Be able to params in rest api methods
   -  `#3433 <https://github.com/h2oai/sparkling-water/issues/3433>`__ - Remove extended jar from the codebase
   -  `#3498 <https://github.com/h2oai/sparkling-water/issues/3498>`__ - Property for Passing Extra Jars to External Backend
   -  `#3549 <https://github.com/h2oai/sparkling-water/issues/3549>`__ - Expose H2OConf Getters and Setters in R
                
-  Improvement
        
   -  `#5501 <https://github.com/h2oai/sparkling-water/issues/5501>`__ - Remove Sparkling Water SVM in favor of H2O one
   -  `#3373 <https://github.com/h2oai/sparkling-water/issues/3373>`__ - Replace Apache Http Client with a Client Supporting Request Streaming
   -  `#3372 <https://github.com/h2oai/sparkling-water/issues/3372>`__ - Separate Http Communication Logic and REST API Methods
   -  `#3396 <https://github.com/h2oai/sparkling-water/issues/3396>`__ - Remove deprecated option externalWriteConfirmationTimeout
   -  `#3405 <https://github.com/h2oai/sparkling-water/issues/3405>`__ - Ensure method prepareDatasetForFitting works in Rest API based mode
   -  `#3404 <https://github.com/h2oai/sparkling-water/issues/3404>`__ - Ensure we don&#39;t call DKV.put in Fit method on H2OALgorithm in case of rest api
   -  `#3403 <https://github.com/h2oai/sparkling-water/issues/3403>`__ - Ensure method preprocessBeforeFitting works in RestApi Mode
   -  `#3417 <https://github.com/h2oai/sparkling-water/issues/3417>`__ - Fix typo in RestCommunication
   -  `#3451 <https://github.com/h2oai/sparkling-water/issues/3451>`__ - Update remaining documentation with new way how to start external backend
   -  `#3448 <https://github.com/h2oai/sparkling-water/issues/3448>`__ - Put sparkling water assembly jar into jars folder in the distribution archive instead into assembly/build/libs
   -  `#3444 <https://github.com/h2oai/sparkling-water/issues/3444>`__ - Make benchmarks up-to-date with removal of extended h2o jar
   -  `#3439 <https://github.com/h2oai/sparkling-water/issues/3439>`__ - Move stacktrace collector extension to extensions submodule
   -  `#3463 <https://github.com/h2oai/sparkling-water/issues/3463>`__ - Remove extra plugin import in :sparkling-water-extensions
   -  `#3462 <https://github.com/h2oai/sparkling-water/issues/3462>`__ - Use enum for H2OColumn (Rest API)
   -  `#3457 <https://github.com/h2oai/sparkling-water/issues/3457>`__ - Move RestAPIUtils to ai.h2o.sparkling package
   -  `#3481 <https://github.com/h2oai/sparkling-water/issues/3481>`__ - Remove unnecessary ExternalH2OBackend.verifyH2OClientCloudUp(conf, nodes) check
   -  `#3480 <https://github.com/h2oai/sparkling-water/issues/3480>`__ - Remove isRestApiBased defined on ExternalH2OBackend as it is already defined on RestApiUtils
   -  `#3479 <https://github.com/h2oai/sparkling-water/issues/3479>`__ - Remove unused H2OSQLContextUtils
   -  `#3478 <https://github.com/h2oai/sparkling-water/issues/3478>`__ - Move H2OFrame to Sparkling Water
   -  `#3477 <https://github.com/h2oai/sparkling-water/issues/3477>`__ - Move RestCommunication to ai.h2o.sparkling package
   -  `#3476 <https://github.com/h2oai/sparkling-water/issues/3476>`__ - No need to check cluster size in manual cluster mode anymore
   -  `#3474 <https://github.com/h2oai/sparkling-water/issues/3474>`__ - Remove deprecated block size configuration
   -  `#3472 <https://github.com/h2oai/sparkling-water/issues/3472>`__ - Move classess in repl to a new package ai.h2o.sparkling
   -  `#3471 <https://github.com/h2oai/sparkling-water/issues/3471>`__ - Move examples to ai.h2o.sparkling package
   -  `#3470 <https://github.com/h2oai/sparkling-water/issues/3470>`__ - Refactor converters
   -  `#3494 <https://github.com/h2oai/sparkling-water/issues/3494>`__ - Remove materialization via .toList.toIterator in H2ORDD and H2ODaframe on external H2O backend
   -  `#3490 <https://github.com/h2oai/sparkling-water/issues/3490>`__ - Remove H2OFrameUtils bridge as not required anymore
   -  `#3487 <https://github.com/h2oai/sparkling-water/issues/3487>`__ - Deprecate sparkSession and sparkContext argument of H2OContext.getOrCreate()
   -  `#3511 <https://github.com/h2oai/sparkling-water/issues/3511>`__ - Create parameterless methods getOrCreate as we don&#39;t need to pass spark anymore
   -  `#3509 <https://github.com/h2oai/sparkling-water/issues/3509>`__ - Remove deprecated enableSSL methods and hide the method
   -  `#3507 <https://github.com/h2oai/sparkling-water/issues/3507>`__ - Remove H2OSecurityBridge
   -  `#3505 <https://github.com/h2oai/sparkling-water/issues/3505>`__ - Publish extensions to maven central
   -  `#3501 <https://github.com/h2oai/sparkling-water/issues/3501>`__ - Remove verbose H2O arg from H2OContext.getOrCreate in python
   -  `#3524 <https://github.com/h2oai/sparkling-water/issues/3524>`__ - Enable compression method for rest api conversions
   -  `#3516 <https://github.com/h2oai/sparkling-water/issues/3516>`__ - Remove rest api client from experimental page in our documentation
   -  `#3542 <https://github.com/h2oai/sparkling-water/issues/3542>`__ - Update experimental doc
   -  `#3541 <https://github.com/h2oai/sparkling-water/issues/3541>`__ - Call print(hc) during first creation of H2OContext.r as in H2OContex.py
   -  `#3539 <https://github.com/h2oai/sparkling-water/issues/3539>`__ - No need to search for client ip in rest api mode
   -  `#3537 <https://github.com/h2oai/sparkling-water/issues/3537>`__ - Deprecate download_h2o_logs on H2OContext.py
   -  `#3535 <https://github.com/h2oai/sparkling-water/issues/3535>`__ - Deprecate get_conf on H2OContext.py
   -  `#3532 <https://github.com/h2oai/sparkling-water/issues/3532>`__ - Expose getDomainValues on H2OMojoModel
   -  `#3557 <https://github.com/h2oai/sparkling-water/issues/3557>`__ - Don&#39;t use allow_client flag in rest api mode
   -  `#3551 <https://github.com/h2oai/sparkling-water/issues/3551>`__ - Mention in migration guide that explicit creation of H2OContext is required to run algo
   -  `#3550 <https://github.com/h2oai/sparkling-water/issues/3550>`__ - Extend REST Errors with Details from Server
   -  `#3548 <https://github.com/h2oai/sparkling-water/issues/3548>`__ - Cleanup, Use H2OContext.ensure in right places
   -  `#3567 <https://github.com/h2oai/sparkling-water/issues/3567>`__ - Deprecate exactLambdas parameter in H2OGLM
   -  `#3565 <https://github.com/h2oai/sparkling-water/issues/3565>`__ - Rename the &#39;setClientPortBase&#39; on H2OConf to &#39;setClientBasePort&#39;
   -  `#3564 <https://github.com/h2oai/sparkling-water/issues/3564>`__ - Rename &#39;setClusterConfigFile&#39; on H2OConf to &#39;setClusterInfoFile&#39;
   -  `#3560 <https://github.com/h2oai/sparkling-water/issues/3560>`__ - Fix doc warning: Could not find any member to link for &quot;org.apache.spark.internal.Logging&quot;
   -  `#3559 <https://github.com/h2oai/sparkling-water/issues/3559>`__ - Fix warning: Could not find any member to link for &quot;IllegalArgumentException&quot;
   -  `#3580 <https://github.com/h2oai/sparkling-water/issues/3580>`__ - Deprecate get_grid_models, get_grid_models_params and get_grid_models_metrics params from H2OGridSearch
   -  `#3578 <https://github.com/h2oai/sparkling-water/issues/3578>`__ - Deprecate initial_score_interval on H2OXGBoost as it&#39;s only H2O&#39;s internal argument
   -  `#3576 <https://github.com/h2oai/sparkling-water/issues/3576>`__ - Deprecate options for disabling or enabling REST api on H2O worker nodes. It needs to be on because of REST client
   -  `#3574 <https://github.com/h2oai/sparkling-water/issues/3574>`__ - Upgrade to Gradle 6.2.2
   -  `#3572 <https://github.com/h2oai/sparkling-water/issues/3572>`__ - Deprecate _score_interval argument as it&#39;s only H2O&#39;s internal argument
   -  `#3570 <https://github.com/h2oai/sparkling-water/issues/3570>`__ - Ensure that web on client is always enabled
   -  `#3589 <https://github.com/h2oai/sparkling-water/issues/3589>`__ - Deprecate learn_rate_annealing as it is not yet supported on H2OXGBoost
   -  `#3586 <https://github.com/h2oai/sparkling-water/issues/3586>`__ - Update SW version on rel branch to 3.28.1.1
   -  `#3584 <https://github.com/h2oai/sparkling-water/issues/3584>`__ - Upgrade to H2O 3.28.1.1
                
-  Engineering Story
        
   -  `#3385 <https://github.com/h2oai/sparkling-water/issues/3385>`__ - Create H2O Extensions Assembly Jar
   -  `#3429 <https://github.com/h2oai/sparkling-water/issues/3429>`__ - Ignore SVM Tests
   -  `#3496 <https://github.com/h2oai/sparkling-water/issues/3496>`__ - Final move - move external backend classes to a new package
   -  `#3512 <https://github.com/h2oai/sparkling-water/issues/3512>`__ - Tests Covering Spark/H2O Frame Conversions
   -  `#3504 <https://github.com/h2oai/sparkling-water/issues/3504>`__ - Hide internal identifyClientIp method
   -  `#3523 <https://github.com/h2oai/sparkling-water/issues/3523>`__ - Benchmarks are failing on exception &quot;VpcLimitExceeded&quot;
   -  `#3521 <https://github.com/h2oai/sparkling-water/issues/3521>`__ - Add Setter Methods of H2OConf to Documentation of Configuration Properties
   -  `#3561 <https://github.com/h2oai/sparkling-water/issues/3561>`__ - Upgrade to Gradle 6.2.1
                
                            
v3.28.0.4-1 (2020-02-25)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.0.4-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.0.4-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.0.4-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.0.4-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.0.4-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.0.4-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.0.4-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.0.4-1-2.4/index.html>`__

-  Bug
        
   -  `#3421 <https://github.com/h2oai/sparkling-water/issues/3421>`__ - Fix kubernetes documentation 
   -  `#3436 <https://github.com/h2oai/sparkling-water/issues/3436>`__ - Sequential grid search should be default
   -  `#3435 <https://github.com/h2oai/sparkling-water/issues/3435>`__ - Remove SPARK_LOG_DIR, SPARK_WORKER_DIR and SPARK_LOCAL_DIRS and use default Spark values
   -  `#3440 <https://github.com/h2oai/sparkling-water/issues/3440>`__ - Stacktrace extension needs to be daemon thread
   -  `#3467 <https://github.com/h2oai/sparkling-water/issues/3467>`__ - Fix path to docker-image-tool.sh in build-kubernetes-images.sh
   -  `#3466 <https://github.com/h2oai/sparkling-water/issues/3466>`__ - Improve kubernetes documentation
   -  `#3465 <https://github.com/h2oai/sparkling-water/issues/3465>`__ - Fix python kubernetes image
   -  `#3461 <https://github.com/h2oai/sparkling-water/issues/3461>`__ - Missing super.preProcessBeforeFit call in child class
   -  `#3456 <https://github.com/h2oai/sparkling-water/issues/3456>`__ - Fix nightly publishing after switching to mavenLocal build in our pipelines
   -  `#3455 <https://github.com/h2oai/sparkling-water/issues/3455>`__ - Test conversion in case  that H2O is running only on subset of executors
   -  `#3475 <https://github.com/h2oai/sparkling-water/issues/3475>`__ - Syntax warning due to comparison of literals using is
   -  `#3495 <https://github.com/h2oai/sparkling-water/issues/3495>`__ - Get transform and transformSchema method of mojo models aligned 
   -  `#3493 <https://github.com/h2oai/sparkling-water/issues/3493>`__ - Fix execution of tests using local-cluster
   -  `#3491 <https://github.com/h2oai/sparkling-water/issues/3491>`__ - Fix intermittent error coming from SparklyR in our tests
   -  `#3488 <https://github.com/h2oai/sparkling-water/issues/3488>`__ - Respect SparkSession of a current environment
   -  `#3503 <https://github.com/h2oai/sparkling-water/issues/3503>`__ - Reference mojo as prostate_mojo.zip instead of prostate.mojo in doc
   -  `#3529 <https://github.com/h2oai/sparkling-water/issues/3529>`__ - Use contextPath instead of context_path
                
-  New Feature
        
   -  `#3392 <https://github.com/h2oai/sparkling-water/issues/3392>`__ - Expose H2O&#39;s Configuration Parameter &#39;-hdfs_config&#39; in Sparkling Water
   -  `#3438 <https://github.com/h2oai/sparkling-water/issues/3438>`__ - Fix intermittent bug in rest api client tests
   -  `#3459 <https://github.com/h2oai/sparkling-water/issues/3459>`__ - AutoML API: expose the new `get_leaderboard` function available in other clients (Py+R)
                
-  Task
        
   -  `#5345 <https://github.com/h2oai/sparkling-water/issues/5345>`__ - Add test for preemption during as_h2o_frame on high concurrency Databricks cluster like scenario
                
-  Improvement
        
   -  `#3389 <https://github.com/h2oai/sparkling-water/issues/3389>`__ - Update Mojo to latest version in Sparkling Water
   -  `#3447 <https://github.com/h2oai/sparkling-water/issues/3447>`__ - Make RSparkling examples up-to-date
   -  `#3446 <https://github.com/h2oai/sparkling-water/issues/3446>`__ - Mention in migration doc that assembly jar location in the distribution archive has changed
   -  `#3443 <https://github.com/h2oai/sparkling-water/issues/3443>`__ - Mention in migration doc that H2OSVM is removed from 3.28.1.1
   -  `#3442 <https://github.com/h2oai/sparkling-water/issues/3442>`__ - Move pipeline prediction test to package ai.h2o.sparkling.ml
   -  `#3441 <https://github.com/h2oai/sparkling-water/issues/3441>`__ - Expose quantile alpha on H2OGBM and H2ODeepLearning
   -  `#3469 <https://github.com/h2oai/sparkling-water/issues/3469>`__ - Warn user that the detailed prediction col format will change starting from the next major release for Binomial, Ordinal &amp; Multinomial prediction
   -  `#3473 <https://github.com/h2oai/sparkling-water/issues/3473>`__ - Deprecate block size configuration
   -  `#3489 <https://github.com/h2oai/sparkling-water/issues/3489>`__ - Upgrade to Gradle 6.2
   -  `#3485 <https://github.com/h2oai/sparkling-water/issues/3485>`__ - Re-enable tests using local-cluster
   -  `#3515 <https://github.com/h2oai/sparkling-water/issues/3515>`__ - Upgrade to new docker image 25
   -  `#3510 <https://github.com/h2oai/sparkling-water/issues/3510>`__ - Deprecate setEnableSSL
   -  `#3502 <https://github.com/h2oai/sparkling-water/issues/3502>`__ - Upgrade to H2O 3.28.0.4
   -  `#3500 <https://github.com/h2oai/sparkling-water/issues/3500>`__ - Deprecate passing arguments via kwargs method in getOrCreate in PySparkling
                
-  Engineering Story
        
   -  `#3453 <https://github.com/h2oai/sparkling-water/issues/3453>`__ - Upgrade to Spark 2.4.5
   -  `#3452 <https://github.com/h2oai/sparkling-water/issues/3452>`__ - Upgrade to a Docker Image with Spark 2.4.5
   -  `#3497 <https://github.com/h2oai/sparkling-water/issues/3497>`__ - Remove Compiler Warning in HasQuantileAlpha.scala
   -  `#3492 <https://github.com/h2oai/sparkling-water/issues/3492>`__ - Test PRs only on Spark 2.1 and Spark 2.4
   -  `#3514 <https://github.com/h2oai/sparkling-water/issues/3514>`__ - Be able to prefetech all Sparkling Water dependencies without building SW
   -  `#3513 <https://github.com/h2oai/sparkling-water/issues/3513>`__ - Move spark.ext.h2o.hdfs_conf Property among Properties of Internal Backend
                
                            
v3.28.0.3-1 (2020-02-06)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.0.3-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.0.3-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.0.3-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.0.3-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.0.3-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.0.3-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.0.3-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.0.3-1-2.4/index.html>`__

-  Bug
        
   -  `#5531 <https://github.com/h2oai/sparkling-water/issues/5531>`__ - Cloud up of SW fails on EMR
   -  `#5445 <https://github.com/h2oai/sparkling-water/issues/5445>`__ - SparklingWater forms only H2O cluster on Azure only with one node
   -  `#3362 <https://github.com/h2oai/sparkling-water/issues/3362>`__ - Support h2o3 mojo prediction in rsparkling
   -  `#3378 <https://github.com/h2oai/sparkling-water/issues/3378>`__ - Add missing &#39;rel-&#39; prefix when suggesting correct H2O package to install in R
   -  `#3399 <https://github.com/h2oai/sparkling-water/issues/3399>`__ - Fix Typo in Backends Documentation
   -  `#3397 <https://github.com/h2oai/sparkling-water/issues/3397>`__ - Add Sparkling Water UI tab only in case the UI is enabled
   -  `#3409 <https://github.com/h2oai/sparkling-water/issues/3409>`__ - Use local maven in our test infra instead of --includeBuild
   -  `#3401 <https://github.com/h2oai/sparkling-water/issues/3401>`__ - Fix R tests
   -  `#3416 <https://github.com/h2oai/sparkling-water/issues/3416>`__ - Fix setNthreads method on H2OConf
   -  `#3411 <https://github.com/h2oai/sparkling-water/issues/3411>`__ - is_internal_secure_connections_enabled method needs to be in SharedBackendConf.py
   -  `#3422 <https://github.com/h2oai/sparkling-water/issues/3422>`__ - Fix jenkins pipeline so it can also run PRE_RELEASE_TESTS
                
-  Improvement
        
   -  `#5410 <https://github.com/h2oai/sparkling-water/issues/5410>`__ - Expose offset_column in XGBoost
   -  `#3319 <https://github.com/h2oai/sparkling-water/issues/3319>`__ - RSparkling in cran should be dummy code to point to our rsparkling in custom repo
   -  `#3357 <https://github.com/h2oai/sparkling-water/issues/3357>`__ - Ensure H2OContext in RSparkling is a class so we don&#39;t have to pass sc to methods asH2OFrame and asDataFrame
   -  `#3379 <https://github.com/h2oai/sparkling-water/issues/3379>`__ - Cleanup package.R in RSparkling
   -  `#3387 <https://github.com/h2oai/sparkling-water/issues/3387>`__ - [Proposal]Rename conversion methods to be consistent with other changes
   -  `#3391 <https://github.com/h2oai/sparkling-water/issues/3391>`__ - Fix ArrayIndexOutOfBoundsException on internal backend
   -  `#3390 <https://github.com/h2oai/sparkling-water/issues/3390>`__ - Remove extra import
   -  `#3388 <https://github.com/h2oai/sparkling-water/issues/3388>`__ - Mention in documentation that High Currency clusters are not yet supported
   -  `#3398 <https://github.com/h2oai/sparkling-water/issues/3398>`__ - Add option to specify full path to hadoop command
   -  `#3407 <https://github.com/h2oai/sparkling-water/issues/3407>`__ - Use ntrees instead of deprecated nEstimators on H2OXGBoost API
   -  `#3406 <https://github.com/h2oai/sparkling-water/issues/3406>`__ - Keep migration guide up-to-date
   -  `#3414 <https://github.com/h2oai/sparkling-water/issues/3414>`__ - Deprecate externalWriteConfirmationTimeout option
   -  `#3413 <https://github.com/h2oai/sparkling-water/issues/3413>`__ - Upgrade to H2O 3.28.0.3
   -  `#3428 <https://github.com/h2oai/sparkling-water/issues/3428>`__ - Make sure getters and setters on python ExternalBackendConf are consistent with scala counterpart
   -  `#3426 <https://github.com/h2oai/sparkling-water/issues/3426>`__ - Make sure getters and setters on python InternalBackendConf are consistent with scala counterpart
   -  `#3424 <https://github.com/h2oai/sparkling-water/issues/3424>`__ - Make sure getters and setters on python SharedBackendConf are consistent with scala counterpart
                
-  Engineering Story
        
   -  `#3386 <https://github.com/h2oai/sparkling-water/issues/3386>`__ - Add Tests Covering Scenarios with XGBoost and Offset Column
                
                            
v3.28.0.2-1 (2020-01-23)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.0.2-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.0.2-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.0.2-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.0.2-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.0.2-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.0.2-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.0.2-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.0.2-1-2.4/index.html>`__

-  Bug
        
   -  `#3376 <https://github.com/h2oai/sparkling-water/issues/3376>`__ - Fix Examples in LDAP and Kerberos Tutorials
   -  `#3374 <https://github.com/h2oai/sparkling-water/issues/3374>`__ - The Second Call of H2OContext.getOrCreate Throws an Exception
                
-  New Feature
        
   -  `#3336 <https://github.com/h2oai/sparkling-water/issues/3336>`__ - Introduce stoppingRounds, stoppingMetric and stoppingTolerance Parameters on GBM, DRF, XGBoost and DeepLearning 
   -  `#3364 <https://github.com/h2oai/sparkling-water/issues/3364>`__ - Enable to Specify Number of Partitions of Virtual Datasets Used in Benchmarks 
                
-  Improvement
        
   -  `#3328 <https://github.com/h2oai/sparkling-water/issues/3328>`__ - Deprecate the r2stopping Parameter on GBM and DRF
   -  `#3359 <https://github.com/h2oai/sparkling-water/issues/3359>`__ - Deprecate using username and password in RSparkling in favor of the spark options used for this
   -  `#3363 <https://github.com/h2oai/sparkling-water/issues/3363>`__ - Remove sctrict version check argument in RSparkling
   -  `#3361 <https://github.com/h2oai/sparkling-water/issues/3361>`__ - Test Spark to H2O Conversions on Big Data 
   -  `#3371 <https://github.com/h2oai/sparkling-water/issues/3371>`__ - Make Execution of Individual Backends Configurable in Benchmarks
   -  `#3375 <https://github.com/h2oai/sparkling-water/issues/3375>`__ - Upgrade to H2O 3.28.0.2
                
-  Engineering Story
        
   -  `#3370 <https://github.com/h2oai/sparkling-water/issues/3370>`__ - Move Model and Algorithm Tests to &#39;ai.h2o.sparkling.ml&#39; Namespace
   -  `#3369 <https://github.com/h2oai/sparkling-water/issues/3369>`__ - Iterate over Transformed DataFrame in H2OFrameToDataFrameConversionBenchmark
                
-  Docs
        
   -  `#3360 <https://github.com/h2oai/sparkling-water/issues/3360>`__ - Update copyright year in conf.py file to include 2020
                
    
v3.28.0.1-1 (2019-12-19)
------------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.0.1-1-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.28.0.1-1-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.0.1-1-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.28.0.1-1-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.0.1-1-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.28.0.1-1-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.0.1-1-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.28.0.1-1-2.4/index.html>`__

-  Bug
        
   -  `#5596 <https://github.com/h2oai/sparkling-water/issues/5596>`__ - [Spark-2.1] Switch minimal java version for Java 1.8
   -  `#5354 <https://github.com/h2oai/sparkling-water/issues/5354>`__ - Run rest api client tests only in external backend mode
   -  `#5350 <https://github.com/h2oai/sparkling-water/issues/5350>`__ - The option &quot;-sw_ext_backend&quot; must be enabled when REST-based client is used
   -  `#5349 <https://github.com/h2oai/sparkling-water/issues/5349>`__ - Try to fix NPE on Spark 2.1, 2.2 and 2.3 related to metadata
   -  `#5348 <https://github.com/h2oai/sparkling-water/issues/5348>`__ - Percentiles Are Not Propagated to Metadata
   -  `#5347 <https://github.com/h2oai/sparkling-water/issues/5347>`__ - Fix uploading nightlies when we build them against H2O branches
   -  `#5343 <https://github.com/h2oai/sparkling-water/issues/5343>`__ - H2OContext.getOrCreate Should Create Only One Cluster in Automatic Mode
   -  `#3294 <https://github.com/h2oai/sparkling-water/issues/3294>`__ - Fix unit_test_utils.assert_h2o_frames_are_identical for Python 2
   -  `#3305 <https://github.com/h2oai/sparkling-water/issues/3305>`__ - Fix documentation warnings
   -  `#3302 <https://github.com/h2oai/sparkling-water/issues/3302>`__ - Fix bug introduced in 3.26.11 - using flatfile for client connection in external backend
   -  `#3307 <https://github.com/h2oai/sparkling-water/issues/3307>`__ - Proper stopping of PySparkling in case of REST API
   -  `#3310 <https://github.com/h2oai/sparkling-water/issues/3310>`__ - Improve exception when the user is not authentification in rest api client
   -  `#3320 <https://github.com/h2oai/sparkling-water/issues/3320>`__ - Fix build with latest AutoML changes
   -  `#3318 <https://github.com/h2oai/sparkling-water/issues/3318>`__ - Make ProxyStarter more robust
   -  `#3327 <https://github.com/h2oai/sparkling-water/issues/3327>`__ - Remove extra pre_create_hook and h2o_connect_hook parameters from H2OContext on PySparkling
   -  `#3326 <https://github.com/h2oai/sparkling-water/issues/3326>`__ - In rest api approach, auto mode, external backend keeps running even if we weren&#39;t able to authentificate
   -  `#3324 <https://github.com/h2oai/sparkling-water/issues/3324>`__ - RSparkling doc is missing library(rsparkling) step
   -  `#3331 <https://github.com/h2oai/sparkling-water/issues/3331>`__ - Check that timeout for pinging the backend is always smaller then the timeout for killing the external cluster
   -  `#3330 <https://github.com/h2oai/sparkling-water/issues/3330>`__ - Fix  Invalid use of BasicClientConnManager error in client-less approach
   -  `#3329 <https://github.com/h2oai/sparkling-water/issues/3329>`__ - Add wait timeout to ConfigurationPropertiesTestSuite.testNotifyLocalPropertyCreatesFile 
   -  `#3335 <https://github.com/h2oai/sparkling-water/issues/3335>`__ - Sparkling Water does not stop automaticaly in client-less mode when hc.stop is not defined
   -  `#3343 <https://github.com/h2oai/sparkling-water/issues/3343>`__ - Client needs to recognize itself as client
   -  `#3347 <https://github.com/h2oai/sparkling-water/issues/3347>`__ - Register shutdown hook after H2O is running to avoid NPE in case app is stopped during start of H2OContext
   -  `#3350 <https://github.com/h2oai/sparkling-water/issues/3350>`__ - Implement retry for rest api requests
                
-  Epic
        
   -  `#5560 <https://github.com/h2oai/sparkling-water/issues/5560>`__ - [PySparkling] Client Separation from Spark Driver
                
-  Story
        
   -  `#5448 <https://github.com/h2oai/sparkling-water/issues/5448>`__ - Convert PySpark DataFrame to H2OFrame without Client 
                
-  New Feature
        
   -  `#5592 <https://github.com/h2oai/sparkling-water/issues/5592>`__ - Expose H2O-3 DRF in Sparkling Water
   -  `#5502 <https://github.com/h2oai/sparkling-water/issues/5502>`__ - Add DRF to grid search
   -  `#5485 <https://github.com/h2oai/sparkling-water/issues/5485>`__ - Create gradle task to create pysparkling docker image for kubernetes
   -  `#5484 <https://github.com/h2oai/sparkling-water/issues/5484>`__ - Create gradle task to create rsparkling docker image for kubernetes
   -  `#5407 <https://github.com/h2oai/sparkling-water/issues/5407>`__ - Document how to use Sparkling Water with Kubernetes
   -  `#5406 <https://github.com/h2oai/sparkling-water/issues/5406>`__ - Create script to generate kubernetes docker images
   -  `#5400 <https://github.com/h2oai/sparkling-water/issues/5400>`__ - Remove announcement service as it is not used
   -  `#5374 <https://github.com/h2oai/sparkling-water/issues/5374>`__ - Ensure external backend (rest api) is stopped in automatic mode if the spark app is killed ( avoid zombie clusters)
   -  `#5372 <https://github.com/h2oai/sparkling-water/issues/5372>`__ - Create UDF for Ordinal Predictions
   -  `#5357 <https://github.com/h2oai/sparkling-water/issues/5357>`__ - Add parallelism option to GridSearch
                
-  Improvement
        
   -  `#4314 <https://github.com/h2oai/sparkling-water/issues/4314>`__ - Remove Deprecated setters on algorithms which has enum as argument
   -  `#5593 <https://github.com/h2oai/sparkling-water/issues/5593>`__ - Expose Number of Trees in SW MOJO
   -  `#5571 <https://github.com/h2oai/sparkling-water/issues/5571>`__ - Remove deprecated parameter colsampleBytree and related methods from H2OXGBoost
   -  `#5570 <https://github.com/h2oai/sparkling-water/issues/5570>`__ - Switch to single value in the predictionCol and put all the details on the detailedPredictionCol
   -  `#5544 <https://github.com/h2oai/sparkling-water/issues/5544>`__ - Use argumentbuilder to build arguments for the external h2o backend
   -  `#5518 <https://github.com/h2oai/sparkling-water/issues/5518>`__ - Remove deprecated option spark.ext.h2o.external.cluster.num.h2o.nodes and related methods
   -  `#5516 <https://github.com/h2oai/sparkling-water/issues/5516>`__ - Remove algos and features in deprecated org.apache.spark.h2o.ml.algos package
   -  `#5515 <https://github.com/h2oai/sparkling-water/issues/5515>`__ - Remove deprecated option spark.ext.h2o.external.read.confirmation.timeout and related getters and setters
   -  `#5504 <https://github.com/h2oai/sparkling-water/issues/5504>`__ - Remove deprecated getLambda &amp; getAlpha getters and related setters
   -  `#5503 <https://github.com/h2oai/sparkling-water/issues/5503>`__ - Remove deprecated getter and setter SelectBestModelDecreasing on H2OGridSearch
   -  `#5464 <https://github.com/h2oai/sparkling-water/issues/5464>`__ - Create breaking changes document in doc there breaking changes so far in 3.28
   -  `#5458 <https://github.com/h2oai/sparkling-water/issues/5458>`__ - Enable to specify outputCols on H2OTargetEncoder
   -  `#5435 <https://github.com/h2oai/sparkling-water/issues/5435>`__ - Deprecate multicast search for cluster in external backend in manual mode
   -  `#5415 <https://github.com/h2oai/sparkling-water/issues/5415>`__ - Change sw version to include also patch within one h2o version
   -  `#5412 <https://github.com/h2oai/sparkling-water/issues/5412>`__ - Migration guide was missing several changes which are already resolved in 3.28
   -  `#5392 <https://github.com/h2oai/sparkling-water/issues/5392>`__ - Expose Extra Http Headers for H2O Nodes
   -  `#5368 <https://github.com/h2oai/sparkling-water/issues/5368>`__ - Remove deprecated option for ipBasedFlatfile

   -  `#5367 <https://github.com/h2oai/sparkling-water/issues/5367>`__ - Ensure worker nodes have always open Flow in the external Backend
   -  `#5339 <https://github.com/h2oai/sparkling-water/issues/5339>`__ - Reuse stopped field from scala backend
   -  `#3296 <https://github.com/h2oai/sparkling-water/issues/3296>`__ - Hide internal fields in H2OContext
   -  `#3295 <https://github.com/h2oai/sparkling-water/issues/3295>`__ - Move stacktrace extension to our sparkling water package ai.h2o.sparkling
   -  `#3300 <https://github.com/h2oai/sparkling-water/issues/3300>`__ - Get Default Values of AutoML Parameters synchronized with H2O-3 
   -  `#3299 <https://github.com/h2oai/sparkling-water/issues/3299>`__ - Avoid Usage of AutoML Deprecations
   -  `#3303 <https://github.com/h2oai/sparkling-water/issues/3303>`__ - Mention that worker nodes in manual modeneed to have rest api available in migration guide
   -  `#3309 <https://github.com/h2oai/sparkling-water/issues/3309>`__ - Add security tests for the client-less approach
   -  `#3308 <https://github.com/h2oai/sparkling-water/issues/3308>`__ - [TEST] Add test for download logs when using rest api client
   -  `#3312 <https://github.com/h2oai/sparkling-water/issues/3312>`__ - Deprecate set_h2o_driver_if, h2o_driver_if and scala counterparts 
   -  `#3311 <https://github.com/h2oai/sparkling-water/issues/3311>`__ - Remove deprecated methods deprecated by [#3311]
   -  `#3317 <https://github.com/h2oai/sparkling-water/issues/3317>`__ - Unify passing of authentication information
   -  `#3315 <https://github.com/h2oai/sparkling-water/issues/3315>`__ - Remove deprecated set_user_name and user_name method on H2OConf in Python
   -  `#3322 <https://github.com/h2oai/sparkling-water/issues/3322>`__ - Version checks can be done via rest API in all cases on External backend
   -  `#3321 <https://github.com/h2oai/sparkling-water/issues/3321>`__ - Lock cloud in case of rest api client, auto mode
   -  `#3325 <https://github.com/h2oai/sparkling-water/issues/3325>`__ - Add test for the zombie cluster in client-less approach
   -  `#3323 <https://github.com/h2oai/sparkling-water/issues/3323>`__ - In client-less tests, verify that stopped cluster contains are shutdown correctly
   -  `#3332 <https://github.com/h2oai/sparkling-water/issues/3332>`__ - Move several check threads under single backend heartbeat thread
   -  `#3334 <https://github.com/h2oai/sparkling-water/issues/3334>`__ - Ensure internal communication does not go throug proxy, no reason for it
   -  `#3333 <https://github.com/h2oai/sparkling-water/issues/3333>`__ - Communicate always via leader node
   -  `#3340 <https://github.com/h2oai/sparkling-water/issues/3340>`__ - Upgrade to H2O 3.28.0.1
   -  `#3339 <https://github.com/h2oai/sparkling-water/issues/3339>`__ - Use Spark for logging on client in case of External backend
   -  `#3338 <https://github.com/h2oai/sparkling-water/issues/3338>`__ - Add test for automatic cluster stopping
   -  `#3337 <https://github.com/h2oai/sparkling-water/issues/3337>`__ - Obtaining nodes can be done via rest API in all cases on External backend
   -  `#3344 <https://github.com/h2oai/sparkling-water/issues/3344>`__ - Watchdog can be replaced by rest API on external backend
   -  `#3346 <https://github.com/h2oai/sparkling-water/issues/3346>`__ - Remove support for multicast cloud up in case of external H2O backend in manual standalone (no Hadoop) mode
   -  `#3345 <https://github.com/h2oai/sparkling-water/issues/3345>`__ - Remove out-dated check for duke library. Sparkling Water package is now fat jar so this issue does not exist
                
-  Engineering Story
        
   -  `#5398 <https://github.com/h2oai/sparkling-water/issues/5398>`__ - Remove unnecessary Log level change
   -  `#5364 <https://github.com/h2oai/sparkling-water/issues/5364>`__ - Tests for Clientless Conversion from H2OFrames to DataFrames
   -  `#5363 <https://github.com/h2oai/sparkling-water/issues/5363>`__ - Configuration File for Tests against H2O Branch
   -  `#5356 <https://github.com/h2oai/sparkling-water/issues/5356>`__ - Adapt internal Target encoding code to latest changes in H2O
   -  `#5353 <https://github.com/h2oai/sparkling-water/issues/5353>`__ - Tests for Clientless Conversion from DataFrames to H2OFrames
   -  `#5352 <https://github.com/h2oai/sparkling-water/issues/5352>`__ - Disable version check in tests on external backend
   -  `#5351 <https://github.com/h2oai/sparkling-water/issues/5351>`__ - spark.ext.h2o.external.disable.version.check was false also when we needed to run rest api tests
   -  `#3301 <https://github.com/h2oai/sparkling-water/issues/3301>`__ - Move remaining java classes under scala dir
   -  `#3304 <https://github.com/h2oai/sparkling-water/issues/3304>`__ - Add Python GBM Test Running with REST-based H2OContext
   -  `#3342 <https://github.com/h2oai/sparkling-water/issues/3342>`__ - Small refactor of ExternalH2OBackend class
   -  `#3341 <https://github.com/h2oai/sparkling-water/issues/3341>`__ - Fix script and integ tests
                
                            
v3.26.11 (2019-12-06)
---------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.11-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.11-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.11-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.11-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.11-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.11-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.11-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.11-2.4/index.html>`__

-  Bug
        
   -  `#5385 <https://github.com/h2oai/sparkling-water/issues/5385>`__ - Fix propagation of internal security conf in Sparkling Water
   -  `#5365 <https://github.com/h2oai/sparkling-water/issues/5365>`__ - Iimplement shutdown hook to ensure H2O will go down on normal stop of Spark
   -  `#5358 <https://github.com/h2oai/sparkling-water/issues/5358>`__ - Fix target encoder multiline doc descriptions
   -  `#5342 <https://github.com/h2oai/sparkling-water/issues/5342>`__ - Don&#39;t need to stop worker nodes in internal backend, spark takes care of it as it shutdowns the executors
   -  `#5341 <https://github.com/h2oai/sparkling-water/issues/5341>`__ - externalCommunicationBlockSizeAsBytes is missing on H2OConf in python
   -  `#5340 <https://github.com/h2oai/sparkling-water/issues/5340>`__ - Fix PipelinePredictionTest and Regenerate Reference Results
   -  `#3291 <https://github.com/h2oai/sparkling-water/issues/3291>`__ - Fix deadlock when user explicitly calls hc.stop()
                
-  New Feature
        
   -  `#3297 <https://github.com/h2oai/sparkling-water/issues/3297>`__ - Upgrade H2O to 3.26.0.11
                
-  Improvement
        
   -  `#5449 <https://github.com/h2oai/sparkling-water/issues/5449>`__ - Run H2O Nodes With Security Parameters
   -  `#5409 <https://github.com/h2oai/sparkling-water/issues/5409>`__ - Expose Offset Column in Supervised Algorithms
   -  `#5391 <https://github.com/h2oai/sparkling-water/issues/5391>`__ - Deprecate `spark.ext.h2o.client.flow.extra.http.headers`
   -  `#5379 <https://github.com/h2oai/sparkling-water/issues/5379>`__ - Correctness Tests for Usage of &#39;offsetCol&#39; with H2OGBM
   -  `#5360 <https://github.com/h2oai/sparkling-water/issues/5360>`__ - Ensure the client has full flatfile in external backend
                
-  Engineering Story
        
   -  `#5394 <https://github.com/h2oai/sparkling-water/issues/5394>`__ - Upgrade to Gradle 5.6.4
   -  `#5390 <https://github.com/h2oai/sparkling-water/issues/5390>`__ - Put h2o-security package into sparkling water assembly
   -  `#5388 <https://github.com/h2oai/sparkling-water/issues/5388>`__ - Simplify distribution of security files
   -  `#5386 <https://github.com/h2oai/sparkling-water/issues/5386>`__ - Enable client mode in Sparkling Water (needs to be done explictly)
   -  `#5366 <https://github.com/h2oai/sparkling-water/issues/5366>`__ - Deprecate h2oNodeWebEnabled for external backend
   -  `#5362 <https://github.com/h2oai/sparkling-water/issues/5362>`__ - Add job to test against rel and master branch of H2O
   -  `#5361 <https://github.com/h2oai/sparkling-water/issues/5361>`__ - Create nightly job where we build sparkling water against h2o branches
   -  `#5359 <https://github.com/h2oai/sparkling-water/issues/5359>`__ - Ensure benchmarks are not run as part of regular build
                
                            
v3.26.10 (2019-11-07)
---------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.10-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.10-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.10-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.10-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.10-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.10-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.10-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.10-2.4/index.html>`__

-  Bug
        
   -  `#5411 <https://github.com/h2oai/sparkling-water/issues/5411>`__ - Fix Propagation of Extra Properties in In Internal Backend
   -  `#5408 <https://github.com/h2oai/sparkling-water/issues/5408>`__ - Fix docker image generation for Scala Sparkling Water in Kuberntes Environment
   -  `#5399 <https://github.com/h2oai/sparkling-water/issues/5399>`__ - MOJO Cache Causes That Scoring Applications Don&#39;t Finish When Everything Is Done
   -  `#5396 <https://github.com/h2oai/sparkling-water/issues/5396>`__ - sparkling-water-utils is not published to maven
   -  `#5395 <https://github.com/h2oai/sparkling-water/issues/5395>`__ - Upgrade H2O to 3.26.0.10
                
                                                                                                                                                                                                            
v3.26.9 (2019-10-31)
--------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.9-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.9-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.9-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.9-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.9-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.9-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.9-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.9-2.4/index.html>`__

-  Bug
        
   -  `#5420 <https://github.com/h2oai/sparkling-water/issues/5420>`__ - The getGridModelsParams() Method of H2OGridSearch Returns Incorrect Values for Nested Hyper-Paremeter Types 
   -  `#5418 <https://github.com/h2oai/sparkling-water/issues/5418>`__ - Scoring package is not published to nexus
   -  `#5416 <https://github.com/h2oai/sparkling-water/issues/5416>`__ - Docs page is always missing last changelog
                
-  Improvement
        
   -  `#5434 <https://github.com/h2oai/sparkling-water/issues/5434>`__ - Retry for conda upload in release pipeline
   -  `#5421 <https://github.com/h2oai/sparkling-water/issues/5421>`__ - Expose Base Port for Worker Nodes in External Backend
   -  `#5419 <https://github.com/h2oai/sparkling-water/issues/5419>`__ - Upgrade to H2O 3.26.0.9
   -  `#5414 <https://github.com/h2oai/sparkling-water/issues/5414>`__ - Enable Users to Specify Extra H2O Parameters 
                
                                                                                                                                                                                        
v3.26.8 (2019-10-18)
--------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.8-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.8-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.8-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.8-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.8-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.8-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.8-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.8-2.4/index.html>`__

-  Bug
        
   -  `#5426 <https://github.com/h2oai/sparkling-water/issues/5426>`__ - Improve Synchronization in H2OMOJOBaseCache
                
-  New Feature
        
   -  `#5432 <https://github.com/h2oai/sparkling-water/issues/5432>`__ - Enable Users to Specify Extra Http Headers for H2O Flow as SW Parameter 
   -  `#5429 <https://github.com/h2oai/sparkling-water/issues/5429>`__ - Enable Users to Specify Block Size of Communication in External Backend
   -  `#5425 <https://github.com/h2oai/sparkling-water/issues/5425>`__ - Expose Property for Setting Lifetime of MOJOs in Cache
                
-  Improvement
        
   -  `#5427 <https://github.com/h2oai/sparkling-water/issues/5427>`__ - Improve Variable Names in the ExternalBackendUtils Class
   -  `#5424 <https://github.com/h2oai/sparkling-water/issues/5424>`__ - Remove Relocation of com.google.protobuf in Assembly Jar
   -  `#5422 <https://github.com/h2oai/sparkling-water/issues/5422>`__ - Upgrade to H2O 3.26.0.8
                
                                                                                                                                                                                        
v3.26.7 (2019-10-11)
--------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.7-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.7-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.7-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.7-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.7-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.7-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.7-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.7-2.4/index.html>`__

-  Bug
        
   -  `#5459 <https://github.com/h2oai/sparkling-water/issues/5459>`__ - Update Documentation of Deploying SW to Azure HDI
   -  `#5440 <https://github.com/h2oai/sparkling-water/issues/5440>`__ - Ensure that after `Cloud size X under Y` failure the rest of the external cluster is killed
                
-  Improvement
        
   -  `#5438 <https://github.com/h2oai/sparkling-water/issues/5438>`__ - Figure out better way of caching MOJO Pipelines in H2OMOJOPipelineModel transformer
   -  `#5430 <https://github.com/h2oai/sparkling-water/issues/5430>`__ - Improve Performance of Loading Pipeline MOJO Files  
                
                                                                                                                                                                                        
v3.26.6 (2019-10-02)
--------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.6-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.6-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.6-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.6-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.6-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.6-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.6-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.6-2.4/index.html>`__

-  Bug
        
   -  `#5474 <https://github.com/h2oai/sparkling-water/issues/5474>`__ - HamOrSparm tests return false for both predictions in scripts tests
   -  `#5469 <https://github.com/h2oai/sparkling-water/issues/5469>`__ -  Fix intermittent NPE in PySparkling with rollups on external backend
   -  `#5468 <https://github.com/h2oai/sparkling-water/issues/5468>`__ - H2OTargetEncoderMOJOModel Returns Wrong Results If Input Cols Are Not Ordered According To Training Dataset
   -  `#5466 <https://github.com/h2oai/sparkling-water/issues/5466>`__ - Intermittent failure during conversion to h2o frame on External backend in PySparking
   -  `#5453 <https://github.com/h2oai/sparkling-water/issues/5453>`__ - Prevent sending empty partitions to external H2O backend
   -  `#5452 <https://github.com/h2oai/sparkling-water/issues/5452>`__ - Fix script test - ham or spam pipeline on grid search
   -  `#5451 <https://github.com/h2oai/sparkling-water/issues/5451>`__ - Pysparkling 2.1 fails on parsing PySpark version
   -  `#5450 <https://github.com/h2oai/sparkling-water/issues/5450>`__ - Revert #5450
                
-  Task
        
   -  `#5475 <https://github.com/h2oai/sparkling-water/issues/5475>`__ - Benchmarks: Report Failure if Execution Goes Wrong 
                
-  Improvement
        
   -  `#5473 <https://github.com/h2oai/sparkling-water/issues/5473>`__ - [Spark2.3]Upgrade to Spark 2.3.4
   -  `#5461 <https://github.com/h2oai/sparkling-water/issues/5461>`__ - Automatically increase client timeout on top of Azure
   -  `#5456 <https://github.com/h2oai/sparkling-water/issues/5456>`__ - Make port 9009 configurable on Azure
   -  `#5437 <https://github.com/h2oai/sparkling-water/issues/5437>`__ - Upgrade H2O to 3.26.0.6
                
-  Engineering Story
        
   -  `#5489 <https://github.com/h2oai/sparkling-water/issues/5489>`__ - Enable all TargetEncoder tests
                
                            
v3.26.5 (2019-09-16)
--------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.5-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.5-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.5-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.5-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.5-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.5-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.5-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.5-2.4/index.html>`__

-  Bug
        
   -  `#5520 <https://github.com/h2oai/sparkling-water/issues/5520>`__ - Fix typo contribution -&gt; contributions on SHAPLY documentation page
   -  `#5510 <https://github.com/h2oai/sparkling-water/issues/5510>`__ - importing pysparkling in Zeppelin fails on SW for 3.26.3
   -  `#5507 <https://github.com/h2oai/sparkling-water/issues/5507>`__ - Add missing namedMojoOutputParameter to PySparkling Algo constructors
   -  `#5506 <https://github.com/h2oai/sparkling-water/issues/5506>`__ - Remove extra asserts for types already covered by type converters
   -  `#5505 <https://github.com/h2oai/sparkling-water/issues/5505>`__ - Improve H2oGridSearch internal handling of Algo + improve API of ordering
   -  `#5499 <https://github.com/h2oai/sparkling-water/issues/5499>`__ - [BUILD] Use numpy compatible with python 2 and python 3
   -  `#5495 <https://github.com/h2oai/sparkling-water/issues/5495>`__ - Jupyter notebook is unable to start kernel for Spark 2.4
   -  `#5493 <https://github.com/h2oai/sparkling-water/issues/5493>`__ - Deprecate cases in H2OMojoPrediction where the prediction column does not directly contain the predicted value.
   -  `#5491 <https://github.com/h2oai/sparkling-water/issues/5491>`__ - Fix IIOB when using calibrated probabilities on MOJO
   -  `#5487 <https://github.com/h2oai/sparkling-water/issues/5487>`__ - PySparkling fails to parse pyspark version with build number, such as 2.3.1.dev0
   -  `#5486 <https://github.com/h2oai/sparkling-water/issues/5486>`__ - Gradle reported success even though the python test failed
   -  `#5481 <https://github.com/h2oai/sparkling-water/issues/5481>`__ - Fix running python tests by changing the env directly
   -  `#5480 <https://github.com/h2oai/sparkling-water/issues/5480>`__ - Script tests are not being executed correctly - some tests are not being executed
   -  `#5478 <https://github.com/h2oai/sparkling-water/issues/5478>`__ - Fix running python integ tests on external backend
                
-  Epic
        
   -  `#4466 <https://github.com/h2oai/sparkling-water/issues/4466>`__ - Benchmarks
                
-  New Feature
        
   -  `#5542 <https://github.com/h2oai/sparkling-water/issues/5542>`__ - Update H2OTargetEncoder according to changes in H2O-3 3.26.0.4 
   -  `#5498 <https://github.com/h2oai/sparkling-water/issues/5498>`__ - Upgrade to Spark 2.4.4
   -  `#5482 <https://github.com/h2oai/sparkling-water/issues/5482>`__ - Automatically configure H2OContext in case we run on DBC in order to correctly show Flow
                
-  Task
        
   -  `#4462 <https://github.com/h2oai/sparkling-water/issues/4462>`__ - Benchmarks: Configuration for External Backend
   -  `#4461 <https://github.com/h2oai/sparkling-water/issues/4461>`__ - Benchmarks: Code Clean up
   -  `#5536 <https://github.com/h2oai/sparkling-water/issues/5536>`__ - Benchmarks: Jenkins Pipeline
   -  `#5476 <https://github.com/h2oai/sparkling-water/issues/5476>`__ - Benchmarks: Automatic Cluster Shutdown after Timeout
                
-  Improvement
        
   -  `#5526 <https://github.com/h2oai/sparkling-water/issues/5526>`__ - Create  gradle task to build scala image for kubernetes
   -  `#5517 <https://github.com/h2oai/sparkling-water/issues/5517>`__ - Remove use of deprecated option spark.ext.h2o.external.cluster.num.h2o.nodes
   -  `#5508 <https://github.com/h2oai/sparkling-water/issues/5508>`__ - Make sure H2OGLM API is consistent with others and does not use the ``labmda_`` hack
   -  `#5617 <https://github.com/h2oai/sparkling-water/issues/5617>`__ - Don&#39;t use strings to define algo name
   -  `#5494 <https://github.com/h2oai/sparkling-water/issues/5494>`__ - Add a note to documentation informing that terraform template is available only for Spark 2.4
   -  `#5479 <https://github.com/h2oai/sparkling-water/issues/5479>`__ - Upgrade H2O to 3.26.0.4
   -  `#5477 <https://github.com/h2oai/sparkling-water/issues/5477>`__ - Remove examples from assembly jar
                
-  Engineering Story
        
   -  `#5523 <https://github.com/h2oai/sparkling-water/issues/5523>`__ - Upgrade version of h2o docker image from 58 to the 64
   -  `#5519 <https://github.com/h2oai/sparkling-water/issues/5519>`__ - Upgrade CI docker image for 19 ( build on latest hadoop docker image hd2.2:64)
   -  `#5514 <https://github.com/h2oai/sparkling-water/issues/5514>`__ - Retrain sms_pipeline_model for PipelinePredictionTest so it uses ai.h2o package
   -  `#5513 <https://github.com/h2oai/sparkling-water/issues/5513>`__ - Generic logic to test parametr passing to algo wrappers on PySParkling
   -  `#5497 <https://github.com/h2oai/sparkling-water/issues/5497>`__ - Upgrade to a docker image with Spark 2.4.4
   -  `#5492 <https://github.com/h2oai/sparkling-water/issues/5492>`__ - Target Encoder Tests Covering Various Order of Columns
   -  `#5488 <https://github.com/h2oai/sparkling-water/issues/5488>`__ - Install Terraform to Docker Image Running Tests 
                
-  Docs
        
   -  `#5509 <https://github.com/h2oai/sparkling-water/issues/5509>`__ - Add Rule of Thumb for Data Conversion
   -  `#5496 <https://github.com/h2oai/sparkling-water/issues/5496>`__ - Document How to Generate Prediction Contributions from an Existing MOJO 
                
    
v3.26.3 (2019-08-28)
--------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.3-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.3-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.3-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.3-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.3-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.3-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.3-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.3-2.4/index.html>`__

-  Bug
        
   -  `#5611 <https://github.com/h2oai/sparkling-water/issues/5611>`__ - Fix bug with setting init on KMeans
   -  `#5610 <https://github.com/h2oai/sparkling-water/issues/5610>`__ - Don&#39;t need to start H2O to initialize algo on PySparkling side
   -  `#5602 <https://github.com/h2oai/sparkling-water/issues/5602>`__ - Remove extra argument on H2OAUtoML pyspark wrapper
   -  `#5597 <https://github.com/h2oai/sparkling-water/issues/5597>`__ - Fix wrong statement regarding version in terraform documentation 
   -  `#5595 <https://github.com/h2oai/sparkling-water/issues/5595>`__ - Properly apply type checks even for None values on all H2OAutoML parameters
   -  `#5590 <https://github.com/h2oai/sparkling-water/issues/5590>`__ - Check if Jar is already attached to the cluster in Initializer
   -  `#5589 <https://github.com/h2oai/sparkling-water/issues/5589>`__ - Extract zip file into temp directory owned and configured by Spark configured by spark.local.dir 
   -  `#5579 <https://github.com/h2oai/sparkling-water/issues/5579>`__ - Rename  colsampleBytree to  colSampleByTree on H2OXGBoost in Scala &amp; Python
   -  `#5576 <https://github.com/h2oai/sparkling-water/issues/5576>`__ - Fix broken link to Running Sparkling Water on supported platforms in the doc
   -  `#5573 <https://github.com/h2oai/sparkling-water/issues/5573>`__ - latest-stable/doc/deployment/pysparkling_pipeline.html is refering to old ratio and predictionCol parameters
   -  `#5572 <https://github.com/h2oai/sparkling-water/issues/5572>`__ - Update doc for RSparkling on Windows for latest RSparkling changes
   -  `#5569 <https://github.com/h2oai/sparkling-water/issues/5569>`__ - Fix warning &#39;H2OMOJOSettings&#39; object has no attribute &#39;_java_obj&#39;
   -  `#5568 <https://github.com/h2oai/sparkling-water/issues/5568>`__ - Fix wrong link to latest spark version in main README
   -  `#5567 <https://github.com/h2oai/sparkling-water/issues/5567>`__ - createTempDit in SharedBackendUtils should create temp fiels in the Spark temp dir
   -  `#5566 <https://github.com/h2oai/sparkling-water/issues/5566>`__ - Fix IP based cloud-up on client side
   -  `#5565 <https://github.com/h2oai/sparkling-water/issues/5565>`__ - Fix getters on MOJO models
   -  `#5564 <https://github.com/h2oai/sparkling-water/issues/5564>`__ - Fix broken links in the documentation (poiting to old release or unexistent locations)
   -  `#5563 <https://github.com/h2oai/sparkling-water/issues/5563>`__ - PySparkling cannot parse embedded version.txt file.
   -  `#5562 <https://github.com/h2oai/sparkling-water/issues/5562>`__ - Verify version between H2O external back-end &amp; H2O client on Spark driver
   -  `#5548 <https://github.com/h2oai/sparkling-water/issues/5548>`__ - Fix get-extended-h2o script to reflect new location of sparkling water releases
   -  `#5546 <https://github.com/h2oai/sparkling-water/issues/5546>`__ - Expose driver if, port, port range and extra memory percent configuration for external H2O cluster
   -  `#5543 <https://github.com/h2oai/sparkling-water/issues/5543>`__ - Fix SpreadRDDBuilder not serializable exception
   -  `#5541 <https://github.com/h2oai/sparkling-water/issues/5541>`__ - Move all pysparkling source files into single src dir
   -  `#5538 <https://github.com/h2oai/sparkling-water/issues/5538>`__ - Fix path to external jars generated by ./gradlew extendJar
   -  `#5534 <https://github.com/h2oai/sparkling-water/issues/5534>`__ - Fix obtaining the version when pysparkling is installed via pip
   -  `#5532 <https://github.com/h2oai/sparkling-water/issues/5532>`__ - Use absolute imports in tests as the relative ones are removed in python3
   -  `#5525 <https://github.com/h2oai/sparkling-water/issues/5525>`__ - startWorkerNodes and startClient was returning hostname instead of ip address
                
-  Story
        
   -  `#5559 <https://github.com/h2oai/sparkling-water/issues/5559>`__ - Conversion to H2OFrame needs to work without running H2O client
                
-  New Feature
        
   -  `#5533 <https://github.com/h2oai/sparkling-water/issues/5533>`__ - GLM no longer use MissingValuesHandling enum from DeepLearning
                
-  Task
        
   -  `#5601 <https://github.com/h2oai/sparkling-water/issues/5601>`__ - Update examples/README file
   -  `#5582 <https://github.com/h2oai/sparkling-water/issues/5582>`__ - Benchmarks: Terraform template for running benchmarks in EMR
   -  `#5547 <https://github.com/h2oai/sparkling-water/issues/5547>`__ - Benchmarks: Name of result file should contain backed and master
   -  `#5537 <https://github.com/h2oai/sparkling-water/issues/5537>`__ - Benchmarks: Gradle Task for Execution of Benchmarks
                
-  Improvement
        
   -  `#4391 <https://github.com/h2oai/sparkling-water/issues/4391>`__ - MOJO depploymet package
   -  `#5613 <https://github.com/h2oai/sparkling-water/issues/5613>`__ - Expose predict_contributions for H2OMOJOModel
   -  `#5607 <https://github.com/h2oai/sparkling-water/issues/5607>`__ - Deprecate H2OMOJOModel, H2OMOJOPipelineModel and H2OMOJOSettings in the org.apache.spark package
   -  `#5605 <https://github.com/h2oai/sparkling-water/issues/5605>`__ - Deprecate algos and features in org.apache.spark package
   -  `#5603 <https://github.com/h2oai/sparkling-water/issues/5603>`__ - Handle sortMetric param in H2OAutoML the same way as other enums
   -  `#5598 <https://github.com/h2oai/sparkling-water/issues/5598>`__ - Immutable projectName on H2OAUtoML
   -  `#5594 <https://github.com/h2oai/sparkling-water/issues/5594>`__ - Upgrade Terraform Templates to AWS Provider 2.23
   -  `#5587 <https://github.com/h2oai/sparkling-water/issues/5587>`__ -  Fix &#39;ai.h2o:sparkling-water-package_2.11:2.4.13&#39;/&#39;h2o_pysparkling_2.4&#39; conflict on Azure Databricks
   -  `#5586 <https://github.com/h2oai/sparkling-water/issues/5586>`__ - Upgrade to mojo2 library v2.1.3
   -  `#5585 <https://github.com/h2oai/sparkling-water/issues/5585>`__ - Avoid null on AutoML include &amp; exlude Algos params
   -  `#5584 <https://github.com/h2oai/sparkling-water/issues/5584>`__ - Apply type converterts to rest of the PySparkling
   -  `#5574 <https://github.com/h2oai/sparkling-water/issues/5574>`__ - Upgrade to H2O 3.26.0.3
   -  `#5561 <https://github.com/h2oai/sparkling-water/issues/5561>`__ - Upgrade Gradle to Gradle 5.6
   -  `#5549 <https://github.com/h2oai/sparkling-water/issues/5549>`__ - Remove unnecessary read confirmation timeout
   -  `#5540 <https://github.com/h2oai/sparkling-water/issues/5540>`__ - Upgrade default instances in terraform templates to M5.xlarge
   -  `#5539 <https://github.com/h2oai/sparkling-water/issues/5539>`__ - Remove unsupported notebook (referencing dead deepwater)
                
-  Engineering Story
        
   -  `#5612 <https://github.com/h2oai/sparkling-water/issues/5612>`__ - Avoid duplication between mojo params and algo params
   -  `#5608 <https://github.com/h2oai/sparkling-water/issues/5608>`__ - Cleanup of PySparkling package -&gt; moving to new package ai.h2o
   -  `#5577 <https://github.com/h2oai/sparkling-water/issues/5577>`__ - Remove unused init_scala_int_session() from PySparkling
   -  `#5550 <https://github.com/h2oai/sparkling-water/issues/5550>`__ - Avoid boiler plate code when introducing new test suite in PySpakrling
                
                            
v3.26.2 (2019-07-30)
--------------------
Downloads:
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.2-2.1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.1/3.26.2-2.1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.2-2.2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.2/3.26.2-2.2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.2-2.3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.3/3.26.2-2.3/index.html>`__
   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.2-2.4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/spark-2.4/3.26.2-2.4/index.html>`__

-  Bug
        
   -  `#4422 <https://github.com/h2oai/sparkling-water/issues/4422>`__ - Restarting h2o cluster makes all Spark Sessions connected to it unusable
   -  `#4380 <https://github.com/h2oai/sparkling-water/issues/4380>`__ - Fix IOOB exception when converting H2OFrame to DataFrame
   -  `#4378 <https://github.com/h2oai/sparkling-water/issues/4378>`__ - Bad quotes in documentation
   -  `#4377 <https://github.com/h2oai/sparkling-water/issues/4377>`__ - Remove extra quote in exception on ExternalH2OBackend
   -  `#4376 <https://github.com/h2oai/sparkling-water/issues/4376>`__ - Fix cloud up in external backend manual mode
   -  `#4375 <https://github.com/h2oai/sparkling-water/issues/4375>`__ - Fix wrong statement in rsparkling documentation
   -  `#4369 <https://github.com/h2oai/sparkling-water/issues/4369>`__ - Fix NPE when reading modelDetails in Mojo
   -  `#4366 <https://github.com/h2oai/sparkling-water/issues/4366>`__ - Use Python formatting for Python in secured_flow.rst
   -  `#4363 <https://github.com/h2oai/sparkling-water/issues/4363>`__ - Fix wrong exception in H2OAutoML sort metric handling
   -  `#4362 <https://github.com/h2oai/sparkling-water/issues/4362>`__ - User setClusterSize instead of deprecated setter in tests
   -  `#4359 <https://github.com/h2oai/sparkling-water/issues/4359>`__ - Nullability tests in DataFrameConverterTest should use data frames with an explicit schema
   -  `#4346 <https://github.com/h2oai/sparkling-water/issues/4346>`__ - Use VectorUDT in RowConverter
   -  `#4341 <https://github.com/h2oai/sparkling-water/issues/4341>`__ - Lower memory requirements in tests
   -  `#4320 <https://github.com/h2oai/sparkling-water/issues/4320>`__ - [Prototype] Switch to using String value on the setters &amp; getters in the ml API on distribution param
   -  `#4318 <https://github.com/h2oai/sparkling-water/issues/4318>`__ - PySparkling can&#39;t be started after version change using pysparkling.sh
   -  `#4312 <https://github.com/h2oai/sparkling-water/issues/4312>`__ - Remove missingValuesHandling param from XGBoost wrapper
   -  `#4305 <https://github.com/h2oai/sparkling-water/issues/4305>`__ - It is no longer possible to specify predictionCol :(
   -  `#4297 <https://github.com/h2oai/sparkling-water/issues/4297>`__ - convertInvalidNumbersToNa missing on PySparkling
   -  `#4296 <https://github.com/h2oai/sparkling-water/issues/4296>`__ - Fix setters which accept both int and float 
   -  `#4295 <https://github.com/h2oai/sparkling-water/issues/4295>`__ - Fix nullableArrayArray param for pyspakrling
   -  `#4291 <https://github.com/h2oai/sparkling-water/issues/4291>`__ - Use absolute imports as the relative ones are removed in python3
   -  `#4289 <https://github.com/h2oai/sparkling-water/issues/4289>`__ - DatasetWrapper should use withColumn insteadOf withColumns method
   -  `#4287 <https://github.com/h2oai/sparkling-water/issues/4287>`__ - Fix tests after modifying allStringsToCategorical
                
-  New Feature
        
   -  `#4334 <https://github.com/h2oai/sparkling-water/issues/4334>`__ - Add Target Encoding to Sparkling Water Python API
   -  `#4313 <https://github.com/h2oai/sparkling-water/issues/4313>`__ - Implement H2OKmeans pipeline wrapper
   -  `#4304 <https://github.com/h2oai/sparkling-water/issues/4304>`__ - Introduce NullableDoubleArrayParam for KMeans
   -  `#4303 <https://github.com/h2oai/sparkling-water/issues/4303>`__ - Documentation of Target Encoder
                
-  Task
        
   -  `#4463 <https://github.com/h2oai/sparkling-water/issues/4463>`__ - Benchmarks: Infrastructure for Getting Information about Execution Details
                
-  Improvement
        
   -  `#4549 <https://github.com/h2oai/sparkling-water/issues/4549>`__ - Add Target Encoding to Sparkling Water Scala API
   -  `#4415 <https://github.com/h2oai/sparkling-water/issues/4415>`__ - Unify ml package accross rel branches
   -  `#4408 <https://github.com/h2oai/sparkling-water/issues/4408>`__ - Unify jenkins scripts &amp; create gradle profiles
   -  `#4384 <https://github.com/h2oai/sparkling-water/issues/4384>`__ - Single execution path for all spark-&gt;h2o frame conversions
   -  `#4372 <https://github.com/h2oai/sparkling-water/issues/4372>`__ - Handle vectors in SparkDataFrameConverter more explicitly
   -  `#4371 <https://github.com/h2oai/sparkling-water/issues/4371>`__ - Specify spark specific source dir per project, so they can differ in subprojects
   -  `#4367 <https://github.com/h2oai/sparkling-water/issues/4367>`__ - Document an example of training AutoML model
   -  `#4365 <https://github.com/h2oai/sparkling-water/issues/4365>`__ - Modify sw_xgboost.rst to use tabs for Python and Scala code
   -  `#4364 <https://github.com/h2oai/sparkling-water/issues/4364>`__ - ML Code simplifications &amp; improvements
   -  `#4357 <https://github.com/h2oai/sparkling-water/issues/4357>`__ - [MAJOR_RELESE] Remove deprecated methods
   -  `#4347 <https://github.com/h2oai/sparkling-water/issues/4347>`__ - Integrate generic conversion logic to data frame conversion to H2O frames
   -  `#4342 <https://github.com/h2oai/sparkling-water/issues/4342>`__ - Improve SNAPSHOT handling
   -  `#4340 <https://github.com/h2oai/sparkling-water/issues/4340>`__ - Jenkins file improvements -&gt; publish nihhtly only if both External &amp; internal test pass for all Spark versions
   -  `#4338 <https://github.com/h2oai/sparkling-water/issues/4338>`__ - Upgrade to H2O 3.26.0.1
   -  `#4337 <https://github.com/h2oai/sparkling-water/issues/4337>`__ - Switch to one version of Sparkling Water
   -  `#4335 <https://github.com/h2oai/sparkling-water/issues/4335>`__ - Upgrade to H2O 3.26.0.2
   -  `#4329 <https://github.com/h2oai/sparkling-water/issues/4329>`__ - Use downloadLogs method from H2O and remove relevant methods on Sparkling Water side
   -  `#4323 <https://github.com/h2oai/sparkling-water/issues/4323>`__ - Fix warninig in python package as SW version no longer starts with spark major version
   -  `#4322 <https://github.com/h2oai/sparkling-water/issues/4322>`__ - Remove duplicate spark version specifier on pysparkling 
   -  `#4317 <https://github.com/h2oai/sparkling-water/issues/4317>`__ - Update build SW doc
   -  `#4316 <https://github.com/h2oai/sparkling-water/issues/4316>`__ - Ignore local-cluster failing tests
   -  `#4315 <https://github.com/h2oai/sparkling-water/issues/4315>`__ - Use string representations instead of enums on Pipeline API
   -  `#4311 <https://github.com/h2oai/sparkling-water/issues/4311>`__ - Refactor parameters into supervised &amp; unsupervised
   -  `#4310 <https://github.com/h2oai/sparkling-water/issues/4310>`__ - Create Supervised &amp; Unsupervised Algorithm
   -  `#4308 <https://github.com/h2oai/sparkling-water/issues/4308>`__ - Document H2OKmeans pipeline wrapper
   -  `#4307 <https://github.com/h2oai/sparkling-water/issues/4307>`__ - Refactor params to supervised and unsupervised on PySparklin side
   -  `#4306 <https://github.com/h2oai/sparkling-water/issues/4306>`__ - Put back constructor checks for Enums on PySparkling side ( accidentally removed)
   -  `#4286 <https://github.com/h2oai/sparkling-water/issues/4286>`__ - Rename H2OTargetEncoderMojoModel to H2OTargetEncoderMOJOModel
                
-  Engineering Story
        
   -  `#4381 <https://github.com/h2oai/sparkling-water/issues/4381>`__ - Integration test for flattening logic
   -  `#4373 <https://github.com/h2oai/sparkling-water/issues/4373>`__ - Micro benchmark for conversion from a DataFrame to H2OFrame 
   -  `#4355 <https://github.com/h2oai/sparkling-water/issues/4355>`__ - Unification of creating header page across different spark versions
   -  `#4302 <https://github.com/h2oai/sparkling-water/issues/4302>`__ - Test passing params to pipeline wrappers of H2O Algos
   -  `#4301 <https://github.com/h2oai/sparkling-water/issues/4301>`__ - No longer need to H2OContext.getOrCreate ini __init__ methods of pysparkling algo wrappers
   -  `#4300 <https://github.com/h2oai/sparkling-water/issues/4300>`__ - Avoid duplicating MojoParams on PySparkling side
   -  `#4299 <https://github.com/h2oai/sparkling-water/issues/4299>`__ - Infrastructure for prediction column with a simple prediction value
   -  `#4298 <https://github.com/h2oai/sparkling-water/issues/4298>`__ - prepare ai.h2o.sparkling structure on PySpakrling side
   -  `#4293 <https://github.com/h2oai/sparkling-water/issues/4293>`__ - Move logic for converting columns to categorical to prepareDatasetForFitting method
                
                            
v2.1.56, v2.2.42, v2.3.31, v2.4.13 (2019-06-24)
-----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/13/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/13/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/31/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/31/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/42/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/42/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/56/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/56/index.html>`__

-  Bug

   -  `#4616 <https://github.com/h2oai/sparkling-water/issues/4616>`__ - Add more logging to discover intermittent RSparkling Issue in jenkins tests
   -  `#4440 <https://github.com/h2oai/sparkling-water/issues/4440>`__ - add back to JavaH2OContext method asDataFrame(.., SQLContext) but deprecated
   -  `#4437 <https://github.com/h2oai/sparkling-water/issues/4437>`__ - Remove mention of H2O UDP from user documentation
   -  `#4436 <https://github.com/h2oai/sparkling-water/issues/4436>`__ - Fix wrong doc in ssl.rst -&gt; val conf: H2OConf = // generate H2OConf file
   -  `#4435 <https://github.com/h2oai/sparkling-water/issues/4435>`__ - Model ID not available on our algo pipeline wrappers
   -  `#4421 <https://github.com/h2oai/sparkling-water/issues/4421>`__ - Follow up fixes after RSparkling change
   -  `#4420 <https://github.com/h2oai/sparkling-water/issues/4420>`__ - Use s3-cli instead of s3cmd because of performance reasons on nightlies
   -  `#4419 <https://github.com/h2oai/sparkling-water/issues/4419>`__ - Fix spinx warning
   -  `#4417 <https://github.com/h2oai/sparkling-water/issues/4417>`__ - Fix dist
   -  `#4416 <https://github.com/h2oai/sparkling-water/issues/4416>`__ - Fix dist structure
   -  `#4414 <https://github.com/h2oai/sparkling-water/issues/4414>`__ - Fix missing rsparkling in dist package
   -  `#4412 <https://github.com/h2oai/sparkling-water/issues/4412>`__ - Scaladoc not uploaded to S3 after porting make-dist to gradle
   -  `#4400 <https://github.com/h2oai/sparkling-water/issues/4400>`__ - Fix wrong links on nightly build page
   -  `#4399 <https://github.com/h2oai/sparkling-water/issues/4399>`__ - Explicitly send hearbeat after we have complete flatfile
   -  `#4398 <https://github.com/h2oai/sparkling-water/issues/4398>`__ - sparkling water package on maven should assembly jar
   -  `#4397 <https://github.com/h2oai/sparkling-water/issues/4397>`__ - gradle.properties in distribution contains wrong version
   -  `#4395 <https://github.com/h2oai/sparkling-water/issues/4395>`__ - Rename SVM to SparkSVM
   -  `#4385 <https://github.com/h2oai/sparkling-water/issues/4385>`__ - Minor documentation fixes

-  New Feature

   -  `#4734 <https://github.com/h2oai/sparkling-water/issues/4734>`__ - Upload RSparkling to S3 in a form of R repository
   -  `#4406 <https://github.com/h2oai/sparkling-water/issues/4406>`__ - Introduce logic flatting data frames with arbitrarily nested structures

-  Improvement

   -  `#4158 <https://github.com/h2oai/sparkling-water/issues/4158>`__ - Include all used dependency licenses in the uber jar.
   -  `#4450 <https://github.com/h2oai/sparkling-water/issues/4450>`__ - Bundle Sparkling Water jar into rsparkling -&gt; making rsparkling version dependent on specific sparkling water
   -  `#4441 <https://github.com/h2oai/sparkling-water/issues/4441>`__ - Unify repl acros different rel branches
   -  `#4433 <https://github.com/h2oai/sparkling-water/issues/4433>`__ - Expose jks_alias in Sparkling Water
   -  `#4432 <https://github.com/h2oai/sparkling-water/issues/4432>`__ - Include SW version in more log statements
   -  `#4428 <https://github.com/h2oai/sparkling-water/issues/4428>`__ - Add additional log to H2O cloudup in internal backend mode
   -  `#4427 <https://github.com/h2oai/sparkling-water/issues/4427>`__ - Create local repo with RSparkling
   -  `#4426 <https://github.com/h2oai/sparkling-water/issues/4426>`__ - [RSparkling] Make installation from S3 the default recommended option
   -  `#4425 <https://github.com/h2oai/sparkling-water/issues/4425>`__ - Move the conversion logic from Spark Row to H2O RowData to a separate entity
   -  `#4424 <https://github.com/h2oai/sparkling-water/issues/4424>`__ - Store H2O models in transient lazy variables of  SW Mojo models
   -  `#4423 <https://github.com/h2oai/sparkling-water/issues/4423>`__ - Make automl tests more deterministic by using max_models instead of max_runtime_secs
   -  `#4418 <https://github.com/h2oai/sparkling-water/issues/4418>`__ - Use readme as main dispatch for documentation
   -  `#4413 <https://github.com/h2oai/sparkling-water/issues/4413>`__ - Remove chache and unpersist call in SpreadRDDBuilder
   -  `#4411 <https://github.com/h2oai/sparkling-water/issues/4411>`__ - Switch to s3 cli on release pipelines
   -  `#4410 <https://github.com/h2oai/sparkling-water/issues/4410>`__ - Use withColumn instead of select in MOJO models
   -  `#4409 <https://github.com/h2oai/sparkling-water/issues/4409>`__ - Fix links to doc &amp; scaladoc on nightly builds
   -  `#4407 <https://github.com/h2oai/sparkling-water/issues/4407>`__ - Upgrade H2O to 3.24.0.5
   -  `#4394 <https://github.com/h2oai/sparkling-water/issues/4394>`__ - Run only last build in jenkins
   -  `#4390 <https://github.com/h2oai/sparkling-water/issues/4390>`__ - Download page is missing one step on RSparkling tab -&gt; library(rsparkling)
   -  `#4388 <https://github.com/h2oai/sparkling-water/issues/4388>`__ - Create maven repo on our s3 for each release and nightly
   -  `#4386 <https://github.com/h2oai/sparkling-water/issues/4386>`__ - Update DBC documentation with respoect to latest RSparkling development


v2.1.55, v2.2.41, v2.3.30, v2.4.12 (2019-06-03)
-----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/12/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/12/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/30/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/30/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/41/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/41/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/55/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/55/index.html>`__

-  Bug

   -  `#4497 <https://github.com/h2oai/sparkling-water/issues/4497>`__ - Unify ratio param across pipeline api
   -  `#4470 <https://github.com/h2oai/sparkling-water/issues/4470>`__ - Use RPC endpoints to orchestrate cloud in internal mode
   -  `#4467 <https://github.com/h2oai/sparkling-water/issues/4467>`__ - Fix doc
   -  `#4457 <https://github.com/h2oai/sparkling-water/issues/4457>`__ - Fix class-loading for Sparkling Water assembly JAR in PySparkling
   -  `#4447 <https://github.com/h2oai/sparkling-water/issues/4447>`__ - Add numpy as PySparkling dependency ( it is required because of Spark but missing from list of dependencies)
   -  `#4446 <https://github.com/h2oai/sparkling-water/issues/4446>`__ - Warn that default value of convertUnknownCategoricalLevelsToNa will be changed to false on GridSearch &amp; AutoML
   -  `#4442 <https://github.com/h2oai/sparkling-water/issues/4442>`__ - Fix wrong fat jar name

-  Task

   -  `#4465 <https://github.com/h2oai/sparkling-water/issues/4465>`__ - Benchmarks: Subproject Skeleton

-  Improvement

   -  `#4544 <https://github.com/h2oai/sparkling-water/issues/4544>`__ - Make sure python zip/wheel is downloadable from our release s3
   -  `#4483 <https://github.com/h2oai/sparkling-water/issues/4483>`__ - On download page -&gt; list all supported minor versions
   -  `#4471 <https://github.com/h2oai/sparkling-water/issues/4471>`__ - Remove Param propagation of MOJOModels from Python to Java
   -  `#4469 <https://github.com/h2oai/sparkling-water/issues/4469>`__ - H2OCommonParams in pysparkling
   -  `#4468 <https://github.com/h2oai/sparkling-water/issues/4468>`__ - Move shared params to H2OCommonParams
   -  `#4460 <https://github.com/h2oai/sparkling-water/issues/4460>`__ - Don&#39;t use deprecated methods
   -  `#4459 <https://github.com/h2oai/sparkling-water/issues/4459>`__ - Warn user that default value of predictionCol on H2OMOJOModel will change in the next major release to  &#39;prediction&#39;
   -  `#4458 <https://github.com/h2oai/sparkling-water/issues/4458>`__ - Upgrade to H2O 3.24.0.4
   -  `#4454 <https://github.com/h2oai/sparkling-water/issues/4454>`__ - Definition of assembly jar via transitive exclusions
   -  `#4453 <https://github.com/h2oai/sparkling-water/issues/4453>`__ - Move ability to change behavior of MOJO models to MOJOLoader
   -  `#4452 <https://github.com/h2oai/sparkling-water/issues/4452>`__ - Move make-dist logic to gradle
   -  `#4451 <https://github.com/h2oai/sparkling-water/issues/4451>`__ - Expose binary model in spark pipeline stage
   -  `#4449 <https://github.com/h2oai/sparkling-water/issues/4449>`__ - Fix xgboost doc
   -  `#4445 <https://github.com/h2oai/sparkling-water/issues/4445>`__ - Rename the &#39;create_from_mojo&#39; method of H2OMOJOModel and H2OMOJOPipelineModel to &#39;createFromMojo&#39;


v2.1.54, v2.2.40, v2.3.29, v2.4.11 (2019-05-17)
-----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/11/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/11/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/29/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/29/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/40/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/40/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/54/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/54/index.html>`__

-  Bug

   -  `#4500 <https://github.com/h2oai/sparkling-water/issues/4500>`__ - Fix constructor of H2OMojoModel
   -  `#4498 <https://github.com/h2oai/sparkling-water/issues/4498>`__ - Remove internal constructors &amp; Deprecate implicit constructor parameters for H2O Algo Spark Estimators( to be the same as in PySparkling)
   -  `#4487 <https://github.com/h2oai/sparkling-water/issues/4487>`__ - Fix version check in PySpakrling shell
   -  `#4479 <https://github.com/h2oai/sparkling-water/issues/4479>`__ - Clean workspace on the hadoop node in integ tests
   -  `#4478 <https://github.com/h2oai/sparkling-water/issues/4478>`__ - Fix inconsistencies between H2OAutoML, H2OGridSearch &amp; H2OALgorithm
   -  `#4476 <https://github.com/h2oai/sparkling-water/issues/4476>`__ - Fix bad representation of predictionCol on H2OMOJOModel
   -  `#4475 <https://github.com/h2oai/sparkling-water/issues/4475>`__ - XGBoost can&#39;t be used in H2OGridSearch pipeline wrapper
   -  `#4474 <https://github.com/h2oai/sparkling-water/issues/4474>`__ - Correctly return mojo model in pysparkling after fit

-  Story

   -  `#4486 <https://github.com/h2oai/sparkling-water/issues/4486>`__ - Remove SparkContext from H2OSchemaUtils
   -  `#4484 <https://github.com/h2oai/sparkling-water/issues/4484>`__ - Upgrade to H2O 3.24.0.3

-  New Feature

   -  `#4508 <https://github.com/h2oai/sparkling-water/issues/4508>`__ - getFeaturesCols() should not return the fold column or weight column
   -  `#4507 <https://github.com/h2oai/sparkling-water/issues/4507>`__ - probability calibration does not work in Sparkling Water Dataframe API

-  Improvement

   -  `#3964 <https://github.com/h2oai/sparkling-water/issues/3964>`__ - Override spark locality so we use only nodes on which h2o is running.
   -  `#4540 <https://github.com/h2oai/sparkling-water/issues/4540>`__ - Improve PySparkling README
   -  `#4495 <https://github.com/h2oai/sparkling-water/issues/4495>`__ - Remove binary H2O model from ML pipelines
   -  `#4494 <https://github.com/h2oai/sparkling-water/issues/4494>`__ - Don&#39;t require initializer call to be called during pysparkling pipelines
   -  `#4493 <https://github.com/h2oai/sparkling-water/issues/4493>`__ - Use default params reader in pipelines
   -  `#4489 <https://github.com/h2oai/sparkling-water/issues/4489>`__ - Non-named columns are long time deprecated. Switch to named columns by default
   -  `#4488 <https://github.com/h2oai/sparkling-water/issues/4488>`__ - Remove six as dependency from PySparkling launcher ( six is no longer dependency)
   -  `#4482 <https://github.com/h2oai/sparkling-water/issues/4482>`__ - Remove unnecessary constructor in helper class
   -  `#4477 <https://github.com/h2oai/sparkling-water/issues/4477>`__ - Add predictionCol to mojo pipeline model


v2.1.53, v2.2.39, v2.3.28, v2.4.10 (2019-04-26)
-----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/10/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/10/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/28/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/28/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/39/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/39/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/53/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/53/index.html>`__

-  Bug

   -  `#4567 <https://github.com/h2oai/sparkling-water/issues/4567>`__ - Fix Sparkling Water 2.1.x compile on Scala 2.10
   -  `#4562 <https://github.com/h2oai/sparkling-water/issues/4562>`__ - RSparkling Can&#39;t be used on Spark 2.4
   -  `#4561 <https://github.com/h2oai/sparkling-water/issues/4561>`__ - Disable gradle daemon via gradle.properties
   -  `#4560 <https://github.com/h2oai/sparkling-water/issues/4560>`__ - Fix org.apache.spark.ml.spark.models.PipelinePredictionTest
   -  `#4553 <https://github.com/h2oai/sparkling-water/issues/4553>`__ - Custom metric not evaluated in internal mode of Sparkling Water
   -  `#4529 <https://github.com/h2oai/sparkling-water/issues/4529>`__ - Change get-extended-jar to use https instead of http
   -  `#4526 <https://github.com/h2oai/sparkling-water/issues/4526>`__ - Fix typo in GLM API - getRemoteCollinearColumns, setRemoteCollinearColumns
   -  `#4524 <https://github.com/h2oai/sparkling-water/issues/4524>`__ - Fix RUnits after upgrading to Gradle 5.3.1
   -  `#4522 <https://github.com/h2oai/sparkling-water/issues/4522>`__ - Deprecate asDataFrame with implicit argument

-  Story

   -  `#4558 <https://github.com/h2oai/sparkling-water/issues/4558>`__ - Introduce new annotation deprecating legacy methods in API
   -  `#4547 <https://github.com/h2oai/sparkling-water/issues/4547>`__ - Rename the &#39;predictionCol&#39; model parameter to &#39;labelCol&#39;
   -  `#4530 <https://github.com/h2oai/sparkling-water/issues/4530>`__ - Introduce mechanism for enabling backward compatibility of MOJO files when properties are renamed

-  New Feature

   -  `#4563 <https://github.com/h2oai/sparkling-water/issues/4563>`__ - Expose weights_column parameter

-  Improvement

   -  `#4568 <https://github.com/h2oai/sparkling-water/issues/4568>`__ - RSparkling: Add ability to add authentication details when calling h2o_context(sc)
   -  `#4566 <https://github.com/h2oai/sparkling-water/issues/4566>`__ - Improve hint description for disabling automatic usage of broadcast joins
   -  `#4557 <https://github.com/h2oai/sparkling-water/issues/4557>`__ - Improve memory efficiency of H2OMOJOPipelineModel
   -  `#4554 <https://github.com/h2oai/sparkling-water/issues/4554>`__ - Simplify Sparkling Water build
   -  `#4552 <https://github.com/h2oai/sparkling-water/issues/4552>`__ - Fix formating in python tests
   -  `#4548 <https://github.com/h2oai/sparkling-water/issues/4548>`__ - Create pysparkling tests report file if it does not exist
   -  `#4546 <https://github.com/h2oai/sparkling-water/issues/4546>`__ - Add fold column to python and scala pipelines
   -  `#4545 <https://github.com/h2oai/sparkling-water/issues/4545>`__ - Automatically download H2O Wheel
   -  `#4543 <https://github.com/h2oai/sparkling-water/issues/4543>`__ - Upgrade to H2O 3.24.0.2
   -  `#4542 <https://github.com/h2oai/sparkling-water/issues/4542>`__ - Remove PySparkling six dependency as it was removed in H2O
   -  `#4541 <https://github.com/h2oai/sparkling-water/issues/4541>`__ - Automatically generate PySparkling README
   -  `#4539 <https://github.com/h2oai/sparkling-water/issues/4539>`__ - Automatically generate last pieces of doc subproject
   -  `#4537 <https://github.com/h2oai/sparkling-water/issues/4537>`__ - Remove suport for testing external cluster in manual mode
   -  `#4535 <https://github.com/h2oai/sparkling-water/issues/4535>`__ - Remove unnecessary branch check
   -  `#4534 <https://github.com/h2oai/sparkling-water/issues/4534>`__ - Remove duplicate readme file (contains old info &amp; the correct info is in doc)
   -  `#4533 <https://github.com/h2oai/sparkling-water/issues/4533>`__ - Remove confusing meetup dir
   -  `#4532 <https://github.com/h2oai/sparkling-water/issues/4532>`__ - Upgrade to Gradle 5.3.1
   -  `#4528 <https://github.com/h2oai/sparkling-water/issues/4528>`__ - Rename the &#39;ignoredColumns&#39; parameter of H2OAutoML to &#39;ignoredCols&#39;
   -  `#4527 <https://github.com/h2oai/sparkling-water/issues/4527>`__ - Remove dependencies to Scala 2.10
   -  `#4521 <https://github.com/h2oai/sparkling-water/issues/4521>`__ - Remove support for Python 2.6 on rel-2.1
   -  `#4520 <https://github.com/h2oai/sparkling-water/issues/4520>`__ - Reformat few python classes
   -  `#4518 <https://github.com/h2oai/sparkling-water/issues/4518>`__ - Parametrize EMR version in templates generation
   -  `#4517 <https://github.com/h2oai/sparkling-water/issues/4517>`__ - Remove old README and DEVEL doc files (not just pointer to new doc)
   -  `#4516 <https://github.com/h2oai/sparkling-water/issues/4516>`__ - Use minSupportedJava for source and target compatibility in build.gradle


v2.1.52, v2.2.38, v2.3.27, v2.4.9 (2019-04-03)
----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/9/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/9/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/27/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/27/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/38/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/38/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/52/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/52/index.html>`__

-  Bug

   -  `#4594 <https://github.com/h2oai/sparkling-water/issues/4594>`__ - Exception when there is a column with BOOLEAN type in dataset during H2OMOJOModel transformation
   -  `#4579 <https://github.com/h2oai/sparkling-water/issues/4579>`__ - In Pysparkling script, setting --driver-class-path influences the environment
   -  `#4578 <https://github.com/h2oai/sparkling-water/issues/4578>`__ - Upgrade to h2O 3.24.0.1
   -  `#4576 <https://github.com/h2oai/sparkling-water/issues/4576>`__ - Use specific metrics in grid search, in the same way as H2O Grid
   -  `#4575 <https://github.com/h2oai/sparkling-water/issues/4575>`__ - Document off heap memory configuration for Spark in Standalone mode/IBM conductor
   -  `#4574 <https://github.com/h2oai/sparkling-water/issues/4574>`__ - Fix random project name generation in H2OAutoML Spark Wrapper

-  New Feature

   -  `#4589 <https://github.com/h2oai/sparkling-water/issues/4589>`__ - Expose *search_criteria* for H2OGridSearch
   -  `#4582 <https://github.com/h2oai/sparkling-water/issues/4582>`__ - expose H2OGridSearch models
   -  `#4573 <https://github.com/h2oai/sparkling-water/issues/4573>`__ - Add includeAlgos to H2o AutoML pipeline stage &amp; ability to ignore XGBoost

-  Improvement

   -  `#4592 <https://github.com/h2oai/sparkling-water/issues/4592>`__ - Add Sparkling Water to Jupyter spark/pyspark kernels in EMR terraform template
   -  `#4585 <https://github.com/h2oai/sparkling-water/issues/4585>`__ - Upgrade build to Gradle 5.2.1
   -  `#4581 <https://github.com/h2oai/sparkling-water/issues/4581>`__ - Integrate with H2O native hive support


v2.1.51, v2.2.37, v2.3.26, v2.4.8 (2019-03-15)
----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/8/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/8/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/26/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/26/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/37/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/37/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/51/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/51/index.html>`__

-  Bug

   -  `#4593 <https://github.com/h2oai/sparkling-water/issues/4593>`__ - Expose missing variables in shared TF EMR SW tamplate

-  Improvement

   -  `#4611 <https://github.com/h2oai/sparkling-water/issues/4611>`__ - Start jupyter notebook with Scala &amp; Python Spark in AWS EMR Terraform template
   -  `#4591 <https://github.com/h2oai/sparkling-water/issues/4591>`__ - Upgrade to H2O 3.22.1.6


v2.1.50, v2.2.36, v2.3.25, v2.4.7 (2019-03-07)
----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/7/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/7/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/25/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/25/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/36/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/36/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/50/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/50/index.html>`__

-  Bug

   -  `#4606 <https://github.com/h2oai/sparkling-water/issues/4606>`__ - hc.stop() shows &#39;exit&#39; not defined error
   -  `#4604 <https://github.com/h2oai/sparkling-water/issues/4604>`__ - Fix RSparkling in case the jars are being fetched from maven
   -  `#4600 <https://github.com/h2oai/sparkling-water/issues/4600>`__ - H2OXgboost pipeline stage does not define updateH2OParams method
   -  `#4597 <https://github.com/h2oai/sparkling-water/issues/4597>`__ - Unique project name in automl to avoid sharing one leaderboard
   -  `#4595 <https://github.com/h2oai/sparkling-water/issues/4595>`__ - Fix grid search pipeline step on pyspark side

-  Improvement

   -  `#4703 <https://github.com/h2oai/sparkling-water/issues/4703>`__ - Document teraform scripts for AWS
   -  `#4666 <https://github.com/h2oai/sparkling-water/issues/4666>`__ - Document using Google Cloud Storage In Sparkling Water
   -  `#4621 <https://github.com/h2oai/sparkling-water/issues/4621>`__ - Speed up conversion between sparse spark vectors  and h2o frames by using sparse new chunk
   -  `#4615 <https://github.com/h2oai/sparkling-water/issues/4615>`__ - Improve terraform templates for AWS EMR and make them part of the release process
   -  `#4607 <https://github.com/h2oai/sparkling-water/issues/4607>`__ - Allow login via ssh to created cluster using terraform
   -  `#4603 <https://github.com/h2oai/sparkling-water/issues/4603>`__ - Add H2OGridSearch pipeline stage to PySpark
   -  `#4601 <https://github.com/h2oai/sparkling-water/issues/4601>`__ - Test GBM Grid Search Scala pipeline step
   -  `#4598 <https://github.com/h2oai/sparkling-water/issues/4598>`__ - Generalize H2OGridSearch Pipeline step to support other available algos
   -  `#4596 <https://github.com/h2oai/sparkling-water/issues/4596>`__ - Upgrade to H2O 3.22.1.5


v2.1.49, v2.2.35, v2.3.24, v2.4.6 (2019-02-18)
----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/6/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/6/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/24/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/24/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/35/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/35/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/49/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/49/index.html>`__

-  Bug

   -  `#4620 <https://github.com/h2oai/sparkling-water/issues/4620>`__ - Fix bug affecting loading pipeline in python when stored in scala
   -  `#4618 <https://github.com/h2oai/sparkling-water/issues/4618>`__ - Fix several cases in spark vector -&gt; h2o conversion

-  Improvement

   -  `#4622 <https://github.com/h2oai/sparkling-water/issues/4622>`__ - Add H2OGLM Wrapper to Sparkling Water
   -  `#4617 <https://github.com/h2oai/sparkling-water/issues/4617>`__ - Update mojo2 to 0.3.16
   -  `#4613 <https://github.com/h2oai/sparkling-water/issues/4613>`__ - Fix s3 bootstrap templates for nightly builds
   -  `#4612 <https://github.com/h2oai/sparkling-water/issues/4612>`__ - Upgrade to H2O 3.22.1.4


v2.1.48, v2.2.34, v2.3.23, v2.4.5 (2019-01-29)
----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/5/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/23/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/23/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/34/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/34/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/48/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/48/index.html>`__

-  Bug

   -  `#4623 <https://github.com/h2oai/sparkling-water/issues/4623>`__ - Upgrade to H2O 3.22.1.3


v2.1.47, v2.2.33, v2.3.22, v2.4.4 (2019-01-21)
----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/4/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/22/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/22/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/33/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/33/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/47/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/47/index.html>`__

-  Bug

   -  `#4627 <https://github.com/h2oai/sparkling-water/issues/4627>`__ - Fix support for unsupervised mojo models

-  Improvement

   -  `#4655 <https://github.com/h2oai/sparkling-water/issues/4655>`__ - Update code to work with latest jetty changes
   -  `#4629 <https://github.com/h2oai/sparkling-water/issues/4629>`__ - Upgrade H2O to 3.22.1.2


v2.1.46, v2.2.32, v2.3.21, v2.4.3 (2019-01-17)
----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/3/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/21/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/21/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/32/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/32/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/46/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/46/index.html>`__

-  Bug

   -  `#4640 <https://github.com/h2oai/sparkling-water/issues/4640>`__ - Cannot serialize DAI model

-  Improvement

   -  `#4643 <https://github.com/h2oai/sparkling-water/issues/4643>`__ - Update to H2O 3.22.0.5
   -  `#4641 <https://github.com/h2oai/sparkling-water/issues/4641>`__ - Enable tabs in the documentation based on the language
   -  `#4636 <https://github.com/h2oai/sparkling-water/issues/4636>`__ - Prepare Terraform scripts for Sparkling Water on EMR
   -  `#4635 <https://github.com/h2oai/sparkling-water/issues/4635>`__ - Use getTimestamp method instead of _timestamp directly


v2.1.45, v2.2.31, v2.3.20, v2.4.2 (2019-01-08)
----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/2/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/20/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/20/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/31/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/31/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/45/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/45/index.html>`__

-  Bug

   -  `#4649 <https://github.com/h2oai/sparkling-water/issues/4649>`__ - NullPointerException at water.H2ONode.openChan(H2ONode.java:417) after upgrade to H2O 3.22.0.3
   -  `#4646 <https://github.com/h2oai/sparkling-water/issues/4646>`__ - Fix test suite to test PySparkling YARN integration tests on external backend as well

-  Task

   -  `#4647 <https://github.com/h2oai/sparkling-water/issues/4647>`__ - Docs: Change copyright year in docs to include 2019

-  Improvement

   -  `#4061 <https://github.com/h2oai/sparkling-water/issues/4061>`__ - Publish PySparkling as conda package
   -  `#4645 <https://github.com/h2oai/sparkling-water/issues/4645>`__ - Update H2O to 3.22.0.4


v2.1.44, v2.2.30, v2.3.19, v2.4.1 (2018-12-27)
----------------------------------------------
Downloads:

   - for Spark 2.4: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.4/1/index.html>`__
   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/19/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/19/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/30/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/30/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/44/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/44/index.html>`__

-  Bug

   -  `#4671 <https://github.com/h2oai/sparkling-water/issues/4671>`__ - Documentation link does not work on the Nightly Bleeding Edge download page
   -  `#4656 <https://github.com/h2oai/sparkling-water/issues/4656>`__ - Fix Travis builds
   -  `#4654 <https://github.com/h2oai/sparkling-water/issues/4654>`__ - Fix Travis builds (test just scala unit tests)

-  Improvement

   -  `#4061 <https://github.com/h2oai/sparkling-water/issues/4061>`__ - Publish PySparkling as conda package
   -  `#4675 <https://github.com/h2oai/sparkling-water/issues/4675>`__ - Fix deprecation warning regarding automl -&gt; AutoML
   -  `#4663 <https://github.com/h2oai/sparkling-water/issues/4663>`__ - Updates to streaming app
   -  `#4662 <https://github.com/h2oai/sparkling-water/issues/4662>`__ - Update to H2O 3.22.0.3
   -  `#4661 <https://github.com/h2oai/sparkling-water/issues/4661>`__ - Upgrade gradle to 4.10.3
   -  `#4660 <https://github.com/h2oai/sparkling-water/issues/4660>`__ - Enable GCS in Sparkling Water
   -  `#4659 <https://github.com/h2oai/sparkling-water/issues/4659>`__ - Properly integrate GCS with Sparkling Water, including test in PySparkling

-  Docs

   -  `#4672 <https://github.com/h2oai/sparkling-water/issues/4672>`__ - Add Installation and Starting instructions to the docs


v2.1.43, v2.2.29, v2.3.18 (2018-11-27)
--------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/18/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/18/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/29/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/29/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/43/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/43/index.html>`__

-  Improvement

   -  `#4677 <https://github.com/h2oai/sparkling-water/issues/4677>`__ - Upgrade H2O to 3.22.0.2


v2.1.42, v2.2.28, v2.3.17 (2018-10-27)
--------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/17/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/17/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/28/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/28/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/42/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/42/index.html>`__

-  Bug

   -  `#4684 <https://github.com/h2oai/sparkling-water/issues/4684>`__ - Fallback to original IP discovery in case we can&#39;t find the same network
   -  `#4683 <https://github.com/h2oai/sparkling-water/issues/4683>`__ - Fix handling time column for mojo pipeline
   -  `#4682 <https://github.com/h2oai/sparkling-water/issues/4682>`__ - Upgrade MOJO to 0.3.17

-  Improvement

   -  `#4710 <https://github.com/h2oai/sparkling-water/issues/4710>`__ - Upgrade H2O to 3.22.0.1


v2.1.41, v2.2.27, v2.3.16 (2018-10-17)
--------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/16/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/16/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/27/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/27/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/41/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/41/index.html>`__

-  Bug

   -  `#4824 <https://github.com/h2oai/sparkling-water/issues/4824>`__ - Enable AutoML tests in Sparkling Water
   -  `#4690 <https://github.com/h2oai/sparkling-water/issues/4690>`__ - Fix isssue with empty queue name by default
   -  `#4689 <https://github.com/h2oai/sparkling-water/issues/4689>`__ - In PySparkling, don&#39;t reconnect if already connected
   -  `#4687 <https://github.com/h2oai/sparkling-water/issues/4687>`__ - Fix warning in doc

-  Improvement

   -  `#4698 <https://github.com/h2oai/sparkling-water/issues/4698>`__ - Sparkling shell ignores parameters after last updates
   -  `#4697 <https://github.com/h2oai/sparkling-water/issues/4697>`__ - Automatic detection of client ip in external backend
   -  `#4696 <https://github.com/h2oai/sparkling-water/issues/4696>`__ - Pysparkling in external backend, manual mode stops the backend cluster, but the cluster should be left intact
   -  `#4695 <https://github.com/h2oai/sparkling-water/issues/4695>`__ - Create nightly release for 2.1, 2.2 and 2.3
   -  `#4694 <https://github.com/h2oai/sparkling-water/issues/4694>`__ - Upgrade to Mojo 0.3.15
   -  `#4693 <https://github.com/h2oai/sparkling-water/issues/4693>`__ - Don&#39;t expose mojo internal types
   -  `#4692 <https://github.com/h2oai/sparkling-water/issues/4692>`__ - More explicit checks for valid values of Backend mode and external backend start mode
   -  `#4691 <https://github.com/h2oai/sparkling-water/issues/4691>`__ - Expose run_as_user for External H2O Backend
   -  `#4686 <https://github.com/h2oai/sparkling-water/issues/4686>`__ - Upgrade H2O to 3.20.0.10


v2.1.40, v2.2.26, v2.3.15 (2018-10-02)
--------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/15/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/15/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/26/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/26/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/40/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/40/index.html>`__

-  Bug

   -  `#4714 <https://github.com/h2oai/sparkling-water/issues/4714>`__ - Fix passing --jars to sparkling-shell
   -  `#4713 <https://github.com/h2oai/sparkling-water/issues/4713>`__ - More robust check for python package in PySparkling shell
   -  `#4707 <https://github.com/h2oai/sparkling-water/issues/4707>`__ - Add missing six dependency to setup.py for PySparkling

-  Improvement

   -  `#4712 <https://github.com/h2oai/sparkling-water/issues/4712>`__ - Mojo pipeline with multiple output columns (and also with dots in the names) does not work in SW
   -  `#4701 <https://github.com/h2oai/sparkling-water/issues/4701>`__ - Upgrade H2O dependency to 3.20.0.9


v2.1.39, v2.2.25, v2.3.14 (2018-09-24)
--------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/14/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/14/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/25/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/25/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/39/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/39/index.html>`__

-  New Feature

   -  `#4735 <https://github.com/h2oai/sparkling-water/issues/4735>`__ - Expose leaderboard on H2OAutoML
   -  `#4733 <https://github.com/h2oai/sparkling-water/issues/4733>`__ - Display Release creation date on the download page

-  Improvement

   -  `#4731 <https://github.com/h2oai/sparkling-water/issues/4731>`__ - remove call to ./gradlew --help in jenkins pipeline
   -  `#4730 <https://github.com/h2oai/sparkling-water/issues/4730>`__ - Ensure that release does not depend on build id
   -  `#4729 <https://github.com/h2oai/sparkling-water/issues/4729>`__ - Automatically update master after RSparkling release with latest version
   -  `#4725 <https://github.com/h2oai/sparkling-water/issues/4725>`__ - [RSparkling] In case only path to SW jar file is specified, discover the version from JAR file instead of requiring it as parameter
   -  `#4724 <https://github.com/h2oai/sparkling-water/issues/4724>`__ - Enable installation ot RSparkling using devtools from Github repo
   -  `#4723 <https://github.com/h2oai/sparkling-water/issues/4723>`__ - Upgrade mojo pipeline to 0.13.2
   -  `#4722 <https://github.com/h2oai/sparkling-water/issues/4722>`__ - Document automatic certificate creation for Flow UI
   -  `#4721 <https://github.com/h2oai/sparkling-water/issues/4721>`__ - PySparkling fails if we specify https argument as part of getOrCreate()
   -  `#4720 <https://github.com/h2oai/sparkling-water/issues/4720>`__ - Document using s3a and s3n on Sparkling Water
   -  `#4719 <https://github.com/h2oai/sparkling-water/issues/4719>`__ - Upgrade to H2O 3.20.0.8
   -  `#4717 <https://github.com/h2oai/sparkling-water/issues/4717>`__ - The shell script bin/pysparkling should print missing dependencies
   -  `#4716 <https://github.com/h2oai/sparkling-water/issues/4716>`__ - Upgrade Gradle to 4.10.2

-  Docs

   -  `#4737 <https://github.com/h2oai/sparkling-water/issues/4737>`__ - Fix link to Installing RSparkling on Windows


v2.1.38, v2.2.24, v2.3.13 (2018-09-14)
--------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/13/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/13/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/24/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/24/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/38/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/38/index.html>`__

-  New Feature

   -  `#4732 <https://github.com/h2oai/sparkling-water/issues/4732>`__ - Upgrade Gradle to 4.10.1

-  Improvement

   -  `#4736 <https://github.com/h2oai/sparkling-water/issues/4736>`__ - Upgrade H2O to 3.20.0.7
   -  `#4728 <https://github.com/h2oai/sparkling-water/issues/4728>`__ - Revert Upgrade to Gradle 4.10.1(bug in Gradle) and upgrade to Gradle 4.0
   -  `#4727 <https://github.com/h2oai/sparkling-water/issues/4727>`__ - Update docs and mention that ORC is supported

-  Docs

   -  `#4738 <https://github.com/h2oai/sparkling-water/issues/4738>`__ - Docs: Add Parquet to list of supported data formats


v2.1.37, v2.2.23, v2.3.12 (2018-08-28)
--------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/12/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/12/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/23/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/23/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/37/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/37/index.html>`__

-  Bug

   -  `#5073 <https://github.com/h2oai/sparkling-water/issues/5073>`__ - Add test for RDD[TimeStamp] -&gt; H2OFrame[Time] -&gt; RDD[Timestamp] conversion
   -  `#5026 <https://github.com/h2oai/sparkling-water/issues/5026>`__ - SVMModelTest is failing
   -  `#4769 <https://github.com/h2oai/sparkling-water/issues/4769>`__ - Fix links on RSparkling Readme page
   -  `#4759 <https://github.com/h2oai/sparkling-water/issues/4759>`__ - Fix typos in documentation
   -  `#4758 <https://github.com/h2oai/sparkling-water/issues/4758>`__ - Fix javadoc on JavaH2OContext
   -  `#4755 <https://github.com/h2oai/sparkling-water/issues/4755>`__ - Setting context path in pysparkling fails to launch h2o
   -  `#4754 <https://github.com/h2oai/sparkling-water/issues/4754>`__ - RSparkling does not respect context path
   -  `#4753 <https://github.com/h2oai/sparkling-water/issues/4753>`__ - Automatically generate the keystore for H2O Flow ssl (self-signed certificates)
   -  `#4752 <https://github.com/h2oai/sparkling-water/issues/4752>`__ - When running in Local mode, we ignore some configuration
   -  `#4751 <https://github.com/h2oai/sparkling-water/issues/4751>`__ - Fix context path value checks
   -  `#4750 <https://github.com/h2oai/sparkling-water/issues/4750>`__ - Use correct scheme in sparkling water when ssl on flow is enabled
   -  `#4749 <https://github.com/h2oai/sparkling-water/issues/4749>`__ - Fix context path setting on RSparkling
   -  `#4740 <https://github.com/h2oai/sparkling-water/issues/4740>`__ - Add context path after value of spark.ext.h2o.client.flow.baseurl.override when specified

-  New Feature

   -  `#4774 <https://github.com/h2oai/sparkling-water/issues/4774>`__ - Integrate XGBoost in Sparkling Water
   -  `#4743 <https://github.com/h2oai/sparkling-water/issues/4743>`__ - Sparkling water External Backend Support in kerberized cluster

-  Task

   -  `#4767 <https://github.com/h2oai/sparkling-water/issues/4767>`__ - Add to docs that pysparkling has a new dependency pyspark

-  Improvement

   -  `#5168 <https://github.com/h2oai/sparkling-water/issues/5168>`__ - JavaH2OContext#asRDD implementation is missing
   -  `#4834 <https://github.com/h2oai/sparkling-water/issues/4834>`__ - Sparkling Water/RSparkling needs to declare additional repository
   -  `#4766 <https://github.com/h2oai/sparkling-water/issues/4766>`__ - Improve Scala Doc API of the support classes
   -  `#4764 <https://github.com/h2oai/sparkling-water/issues/4764>`__ - Update Gradle Spinx libraries - faster documentation builds
   -  `#4763 <https://github.com/h2oai/sparkling-water/issues/4763>`__ - Create abstract class from creating parameters from Enum for Sparkling Water pipelines
   -  `#4762 <https://github.com/h2oai/sparkling-water/issues/4762>`__ - [PySparkling] Fix Wrong H2O version detection on latest bundled H2Os
   -  `#4761 <https://github.com/h2oai/sparkling-water/issues/4761>`__ - Add timeouts &amp; retries for docker pull
   -  `#4757 <https://github.com/h2oai/sparkling-water/issues/4757>`__ - Document using PySparkling on the edge node ( EMR)
   -  `#4748 <https://github.com/h2oai/sparkling-water/issues/4748>`__ - Upgrade H2O to 3.20.0.6
   -  `#4744 <https://github.com/h2oai/sparkling-water/issues/4744>`__ - Fix EMR bootstrap scripts
   -  `#4742 <https://github.com/h2oai/sparkling-water/issues/4742>`__ - Add option which can be used to change the flow address which is printed out after H2OConetext started
   -  `#4741 <https://github.com/h2oai/sparkling-water/issues/4741>`__ - Document how to run Sparkling Water on kerberized cluster


v2.1.36, v2.2.22, v2.3.11 (2018-08-09)
--------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/11/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/11/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/22/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/22/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/36/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/36/index.html>`__

-  Bug

   -  `#4783 <https://github.com/h2oai/sparkling-water/issues/4783>`__ - Change maintainer of RSparkling to jakub@h2o.ai
   -  `#4782 <https://github.com/h2oai/sparkling-water/issues/4782>`__ - Fix Content of RSparkling release table
   -  `#4781 <https://github.com/h2oai/sparkling-water/issues/4781>`__ - Allow passing custom cars when running ./bin/sparkling/shell
   -  `#4779 <https://github.com/h2oai/sparkling-water/issues/4779>`__ - Fix CRAN issues of Rsparkling
   -  `#4773 <https://github.com/h2oai/sparkling-water/issues/4773>`__ - Fix wrong comparison of versions when detecing other h2o versions in PySparkling
   -  `#4772 <https://github.com/h2oai/sparkling-water/issues/4772>`__ - Set up client_disconnect_timeout correctly in context on External backend, auto  mode
   -  `#4771 <https://github.com/h2oai/sparkling-water/issues/4771>`__ - Fix missing mojo impl artifact when running pysparkling tests in jenkins

-  Task

   -  `#4079 <https://github.com/h2oai/sparkling-water/issues/4079>`__ - Add to doc that  100 columns are displayed in the preview data by default

-  Improvement

   -  `#4000 <https://github.com/h2oai/sparkling-water/issues/4000>`__ - Update PySparkling Notebooks to work for Python 3
   -  `#4164 <https://github.com/h2oai/sparkling-water/issues/4164>`__ - List nodes and driver memory in Spark UI - SParkling Water Tab
   -  `#4844 <https://github.com/h2oai/sparkling-water/issues/4844>`__ - Use Mojo Pipeline API in Sparkling Water
   -  `#4785 <https://github.com/h2oai/sparkling-water/issues/4785>`__ - Port documentation for mojo pipeline on Spark to SW repo
   -  `#4784 <https://github.com/h2oai/sparkling-water/issues/4784>`__ - Upgrade Mojo 2 in SW to 0.11.0
   -  `#4778 <https://github.com/h2oai/sparkling-water/issues/4778>`__ - Upgrade H2O to 3.20.0.5
   -  `#4777 <https://github.com/h2oai/sparkling-water/issues/4777>`__ - Need ability to disable Flow UI for Sparkling-Water
   -  `#4775 <https://github.com/h2oai/sparkling-water/issues/4775>`__ - Verify that we are running on correct Spark for PySparkling at init time
   -  `#4770 <https://github.com/h2oai/sparkling-water/issues/4770>`__ - Cache also test and runtime dependencies in docker image

-  Docs

   -  `#4808 <https://github.com/h2oai/sparkling-water/issues/4808>`__ - Add &quot;How to&quot; for using Sparkling Water on Google Cloud Dataproc


v2.1.35, v2.2.21, v2.3.10 (2018-08-01)
--------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/10/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/10/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/21/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/21/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/35/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/35/index.html>`__

-  Bug

   -  `#4851 <https://github.com/h2oai/sparkling-water/issues/4851>`__ - Automate releases of RSparkling and create release pipeline for this release proccess
   -  `#4843 <https://github.com/h2oai/sparkling-water/issues/4843>`__ - Add missing repository to the documentation
   -  `#4810 <https://github.com/h2oai/sparkling-water/issues/4810>`__ - Fix Sphinx gradle plugin, the latest version does not work
   -  `#4809 <https://github.com/h2oai/sparkling-water/issues/4809>`__ - Stabilize releasing to Nexus Repository
   -  `#4801 <https://github.com/h2oai/sparkling-water/issues/4801>`__ - Do not stop external H2O backend in case of manual start mode
   -  `#4796 <https://github.com/h2oai/sparkling-water/issues/4796>`__ - Fix RSparkling README style issues
   -  `#4795 <https://github.com/h2oai/sparkling-water/issues/4795>`__ - Fix address for fetching H2O R package in nightly tests
   -  `#4793 <https://github.com/h2oai/sparkling-water/issues/4793>`__ - Add option to ignore SPARK_PUBLIC_DNS
   -  `#4792 <https://github.com/h2oai/sparkling-water/issues/4792>`__ - Add option which ensures that items in flatfile are translated to IP address
   -  `#4787 <https://github.com/h2oai/sparkling-water/issues/4787>`__ - Deprecate old behaviour of mojo pipeline output in SW

-  Improvement

   -  `#5110 <https://github.com/h2oai/sparkling-water/issues/5110>`__ - Warn if user&#39;s h2o in python env is different then the one bundled in pysparkling
   -  `#4833 <https://github.com/h2oai/sparkling-water/issues/4833>`__ - Move Rsparkling to Sparkling Water repo
   -  `#4813 <https://github.com/h2oai/sparkling-water/issues/4813>`__ - Upgrade Gradle to 4.9
   -  `#4802 <https://github.com/h2oai/sparkling-water/issues/4802>`__ - Fix issues when stopping Sparkling Water (Scala) in yarn-cluster mode for external Backend
   -  `#4797 <https://github.com/h2oai/sparkling-water/issues/4797>`__ - RSparkling should run tests in both, external and internal mode
   -  `#4791 <https://github.com/h2oai/sparkling-water/issues/4791>`__ - Upgrade H2O to 3.20.0.4
   -  `#4789 <https://github.com/h2oai/sparkling-water/issues/4789>`__ - Expose port offset in Sparkling Water
   -  `#4786 <https://github.com/h2oai/sparkling-water/issues/4786>`__ - Remove confusing message about stopping H2OContext in PySparkling


v2.1.34, v2.2.20, v2.3.9 (2018-07-16)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/9/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/9/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/20/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/20/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/34/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/34/index.html>`__

-  Bug

   -  `#4852 <https://github.com/h2oai/sparkling-water/issues/4852>`__ - Upgrade Gradle to 4.8.1
   -  `#4850 <https://github.com/h2oai/sparkling-water/issues/4850>`__ - Upgrade Mojo2 version to 0.10.7
   -  `#4845 <https://github.com/h2oai/sparkling-water/issues/4845>`__ - Fix issues when stopping Sparkling Water (Scala) in yarn-cluster mode
   -  `#4829 <https://github.com/h2oai/sparkling-water/issues/4829>`__ - Fix missing aposthrope in documentation
   -  `#4825 <https://github.com/h2oai/sparkling-water/issues/4825>`__ - Disable temporarily AutoML tests in Sparkling Water

-  New Feature

   -  `#4926 <https://github.com/h2oai/sparkling-water/issues/4926>`__ - Implement Synchronous and Asynchronous Scala cell behaviour

-  Improvement

   -  `#4907 <https://github.com/h2oai/sparkling-water/issues/4907>`__ - Don&#39;t parse types again when passing data to mojo pipeline
   -  `#4868 <https://github.com/h2oai/sparkling-water/issues/4868>`__ - Several Scala cell improvements in H2O flow
   -  `#4867 <https://github.com/h2oai/sparkling-water/issues/4867>`__ - Make sure that we can use schemes unsupported by H2O in H2O Confoguration
   -  `#4865 <https://github.com/h2oai/sparkling-water/issues/4865>`__ - Port AWS preparation scripts into SW codebase
   -  `#4860 <https://github.com/h2oai/sparkling-water/issues/4860>`__ - Add support for queuing of Scala cell jobs
   -  `#4840 <https://github.com/h2oai/sparkling-water/issues/4840>`__ - Wrong Spark version in documentation
   -  `#4839 <https://github.com/h2oai/sparkling-water/issues/4839>`__ - Upgrade to Spark 2.1.3
   -  `#4837 <https://github.com/h2oai/sparkling-water/issues/4837>`__ - Dockerize Sparkling Water release pipeline
   -  `#4835 <https://github.com/h2oai/sparkling-water/issues/4835>`__ - Clean gradle build with regards to mojo2
   -  `#4832 <https://github.com/h2oai/sparkling-water/issues/4832>`__ - Upgrade H2O to 3.20.0.3
   -  `#4826 <https://github.com/h2oai/sparkling-water/issues/4826>`__ - Expose AutoML max models

-  Docs

   -  `#4876 <https://github.com/h2oai/sparkling-water/issues/4876>`__ - Add section for using Sparkling Water with AWS


v2.1.33, v2.2.19, v2.3.8 (2018-06-18)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/8/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/8/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/19/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/19/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/33/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/33/index.html>`__

-  Improvement

   -  `#4869 <https://github.com/h2oai/sparkling-water/issues/4869>`__ - Upgrade H2O to 3.20.0.2


v2.1.32, v2.2.18, v2.3.7 (2018-06-18)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/7/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/7/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/18/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/18/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/32/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/32/index.html>`__

-  Bug

   -  `#4893 <https://github.com/h2oai/sparkling-water/issues/4893>`__ - Upgrade Gradle to 4.8 (publishing plugin)
   -  `#4882 <https://github.com/h2oai/sparkling-water/issues/4882>`__ - Fix reference to local-cluster on download page
   -  `#4874 <https://github.com/h2oai/sparkling-water/issues/4874>`__ - Update Hadoop version on download page
   -  `#4873 <https://github.com/h2oai/sparkling-water/issues/4873>`__ - Fix Script tests on Dockerized Jenkins infrastructure
   -  `#4872 <https://github.com/h2oai/sparkling-water/issues/4872>`__ - Call h2oContext.stop after ham or spam Scala example
   -  `#4871 <https://github.com/h2oai/sparkling-water/issues/4871>`__ - Add mising description in publish.gradle

-  Improvement

   -  `#4894 <https://github.com/h2oai/sparkling-water/issues/4894>`__ - Modify the hadoop launch command on download page
   -  `#4881 <https://github.com/h2oai/sparkling-water/issues/4881>`__ - Upgrade H2O to 3.20.0.1
   -  `#4880 <https://github.com/h2oai/sparkling-water/issues/4880>`__ - Update Mojo2 to 0.10.4
   -  `#4875 <https://github.com/h2oai/sparkling-water/issues/4875>`__ - Print output of script tests


v2.1.31, v2.2.17, v2.3.6 (2018-06-13)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/6/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/6/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/17/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/17/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/31/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/31/index.html>`__

-  Bug

   -  `#4903 <https://github.com/h2oai/sparkling-water/issues/4903>`__ - Expose methods to get input/output names in H2OMOJOPipelineModel
   -  `#4895 <https://github.com/h2oai/sparkling-water/issues/4895>`__ - Print Warning when spark-home is defined on PATH
   -  `#4892 <https://github.com/h2oai/sparkling-water/issues/4892>`__ - Create &amp; fix test in PySparkling for named mojo columns
   -  `#4890 <https://github.com/h2oai/sparkling-water/issues/4890>`__ - Fix &amp; more readable test
   -  `#4889 <https://github.com/h2oai/sparkling-water/issues/4889>`__ - Better Naming of the UDF method to obtain predictions
   -  `#4885 <https://github.com/h2oai/sparkling-water/issues/4885>`__ - Add repository to build required by xgboost-predictor

-  Story

   -  `#4898 <https://github.com/h2oai/sparkling-water/issues/4898>`__ - Upgrade Mojo2 to latest version

-  Improvement

   -  `#4914 <https://github.com/h2oai/sparkling-water/issues/4914>`__ - Verify that Spark time column representation can be digested by Mojo2
   -  `#4905 <https://github.com/h2oai/sparkling-water/issues/4905>`__ - Document Kerberos on Sparkling Water
   -  `#4904 <https://github.com/h2oai/sparkling-water/issues/4904>`__ - Update use from maven on sparkling water download page
   -  `#4902 <https://github.com/h2oai/sparkling-water/issues/4902>`__ - Make use of output types when creating Spark DataFrame out of mojo2 predicted values
   -  `#4901 <https://github.com/h2oai/sparkling-water/issues/4901>`__ - Create spark UDF used to extract predicted values
   -  `#4900 <https://github.com/h2oai/sparkling-water/issues/4900>`__ - Sparkling Water py should require pyspark dependency
   -  `#5615 <https://github.com/h2oai/sparkling-water/issues/5615>`__ - Upgrade MojoPipeline to 0.10.0
   -  `#4899 <https://github.com/h2oai/sparkling-water/issues/4899>`__ - Upgrade H2O to 3.18.0.11


v2.1.30, v2.2.16, v2.3.5 (2018-05-23)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/5/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/16/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/16/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/30/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/30/index.html>`__

-  Bug

   -  `#4911 <https://github.com/h2oai/sparkling-water/issues/4911>`__ - Enforce system level properties in SW

-  Improvement

   -  `#4908 <https://github.com/h2oai/sparkling-water/issues/4908>`__ - Upgrade H2O to 3.18.0.10
   -  `#4906 <https://github.com/h2oai/sparkling-water/issues/4906>`__ - Remove GA from Sparkling Water


v2.1.29, v2.2.15, v2.3.4 (2018-05-18)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/4/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/15/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/15/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/29/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/29/index.html>`__

-  Bug

   -  `#4917 <https://github.com/h2oai/sparkling-water/issues/4917>`__ - Add support for converting empty dataframe/RDD in Python and Scala to H2OFrame
   -  `#4912 <https://github.com/h2oai/sparkling-water/issues/4912>`__ - Remove withCustomCommitsState in pipelines as it&#39;s now duplicating Github
   -  `#4910 <https://github.com/h2oai/sparkling-water/issues/4910>`__ - Fix data obtaining for mojo pipeline
   -  `#4909 <https://github.com/h2oai/sparkling-water/issues/4909>`__ - Upgrade Mojo pipeline to 0.9.9


v2.1.28, v2.2.14, v2.3.3 (2018-05-15)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/3/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/14/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/14/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/28/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/28/index.html>`__

-  Bug

   -  `#4935 <https://github.com/h2oai/sparkling-water/issues/4935>`__ - Enable running MOJO spark pipeline without H2O init
   -  `#4927 <https://github.com/h2oai/sparkling-water/issues/4927>`__ - Local creation of Sparkling Water does not work anymore.
   -  `#4173 <https://github.com/h2oai/sparkling-water/issues/4173>`__ - Check shape of H2O frame after the conversion from Spark frame
   -  `#4919 <https://github.com/h2oai/sparkling-water/issues/4919>`__ - External Backend stored sparse vector values incorrectly

-  Improvement

   -  `#4923 <https://github.com/h2oai/sparkling-water/issues/4923>`__ - Type checking in PySparkling pipelines
   -  `#4921 <https://github.com/h2oai/sparkling-water/issues/4921>`__ - Small refactoring in identifiers
   -  `#4920 <https://github.com/h2oai/sparkling-water/issues/4920>`__ - Explicitly set source and target java versions
   -  `#4916 <https://github.com/h2oai/sparkling-water/issues/4916>`__ - Upgrade H2O to 3.18.0.9
   -  `#4915 <https://github.com/h2oai/sparkling-water/issues/4915>`__ - Upgrade Mojo pipeline dependency to 0.9.8
   -  `#4913 <https://github.com/h2oai/sparkling-water/issues/4913>`__ - Add test checking column names and types between spark and mojo2


v2.1.27, v2.2.13, v2.3.2 (2018-05-02)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/2/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/13/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/13/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/27/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/27/index.html>`__

-  Bug

   -  `#4138 <https://github.com/h2oai/sparkling-water/issues/4138>`__ - Process steam handle and use it for connection to external h2o cluster
   -  `#4930 <https://github.com/h2oai/sparkling-water/issues/4930>`__ - Require correct colorama version
   -  `#4929 <https://github.com/h2oai/sparkling-water/issues/4929>`__ - Fix Windows starting scripts
   -  `#4928 <https://github.com/h2oai/sparkling-water/issues/4928>`__ - Fix NPE in mojo pipeline predictions

-  New Feature

   -  `#4925 <https://github.com/h2oai/sparkling-water/issues/4925>`__ - Change color highlight in scala cell as it is too dark

-  Improvement

   -  `#4937 <https://github.com/h2oai/sparkling-water/issues/4937>`__ - Upgrade H2O to 3.18.0.8
   -  `#4936 <https://github.com/h2oai/sparkling-water/issues/4936>`__ - Update Mojo2 dependency to one which is compatible with Java7
   -  `#4934 <https://github.com/h2oai/sparkling-water/issues/4934>`__ - Spark Pipeline imports do not work in PySparkling
   -  `#4933 <https://github.com/h2oai/sparkling-water/issues/4933>`__ - Add ability to convert specific columns to categoricals in Sparkling Water pipelines
   -  `#4932 <https://github.com/h2oai/sparkling-water/issues/4932>`__ - Sparkling Water pipelines add duplicate response column to the list of features


v2.1.26, v2.2.12, v2.3.1 (2018-04-19)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/1/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/12/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/12/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/26/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/26/index.html>`__

-  Bug

   -  `#4248 <https://github.com/h2oai/sparkling-water/issues/4248>`__ - Enable using sparkling water maven packages in databricks cloud
   -  `#4963 <https://github.com/h2oai/sparkling-water/issues/4963>`__ - Documentation fixes
   -  `#4960 <https://github.com/h2oai/sparkling-water/issues/4960>`__ - Add missing seed argument to H2OAutoml pipeline step
   -  `#4956 <https://github.com/h2oai/sparkling-water/issues/4956>`__ - Point to proper web-based docs
   -  `#4954 <https://github.com/h2oai/sparkling-water/issues/4954>`__ - Use parquet provided by Spark
   -  `#4953 <https://github.com/h2oai/sparkling-water/issues/4953>`__ - Automatically update redirect table as part of release pipeline
   -  `#4946 <https://github.com/h2oai/sparkling-water/issues/4946>`__ - Fix exporting and importing of pipeline steps and mojo models to and from HDFS

-  Improvement

   -  `#4977 <https://github.com/h2oai/sparkling-water/issues/4977>`__ - Integrate &amp; Test Mojo Pipeline with Sparkling Water
   -  `#4961 <https://github.com/h2oai/sparkling-water/issues/4961>`__ - Upgrade H2O to 3.18.0.7
   -  `#4959 <https://github.com/h2oai/sparkling-water/issues/4959>`__ - Expose context_path in Sparkling Water
   -  `#4957 <https://github.com/h2oai/sparkling-water/issues/4957>`__ - Create additional test verifying that the new light endpoint works as expected
   -  `#4952 <https://github.com/h2oai/sparkling-water/issues/4952>`__ - Additional link to documentation
   -  `#4950 <https://github.com/h2oai/sparkling-water/issues/4950>`__ - Remove references to Sparkling Water 2.0
   -  `#4948 <https://github.com/h2oai/sparkling-water/issues/4948>`__ - Reduce time of H2OAutoml step in pipeline tests to 1 minute
   -  `#4944 <https://github.com/h2oai/sparkling-water/issues/4944>`__ - Upgrade to Gradle 4.7


v2.1.25, v2.2.11, v2.3.0 (2018-03-29)
-------------------------------------
Downloads:

   - for Spark 2.3: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.3/0/index.html>`__
   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/11/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/11/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/25/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/25/index.html>`__

-  Bug

   -  `#4224 <https://github.com/h2oai/sparkling-water/issues/4224>`__ - Intermittent script test issue on external backend
   -  `#4194 <https://github.com/h2oai/sparkling-water/issues/4194>`__ - Mark Spark dependencies as provided on artefacts published to maven
   -  `#4181 <https://github.com/h2oai/sparkling-water/issues/4181>`__ - Increase timeout for conversion in pyunit test for external cluster
   -  `#4989 <https://github.com/h2oai/sparkling-water/issues/4989>`__ - Fix doc artefact publication
   -  `#4986 <https://github.com/h2oai/sparkling-water/issues/4986>`__ - Remove support for downloading H2O logs from Spark UI
   -  `#4983 <https://github.com/h2oai/sparkling-water/issues/4983>`__ - Fix coding style issue
   -  `#4980 <https://github.com/h2oai/sparkling-water/issues/4980>`__ - Fix import
   -  `#4973 <https://github.com/h2oai/sparkling-water/issues/4973>`__ - sparkling water from maven does not know the stacktrace_collector_interval option
   -  `#4972 <https://github.com/h2oai/sparkling-water/issues/4972>`__ - Handle nulls properly in H2OMojoModel

-  New Feature

   -  `#4198 <https://github.com/h2oai/sparkling-water/issues/4198>`__ - [PySparkling] Check for correct data type as part of as_h2o_frame

-  Improvement

   -  `#4188 <https://github.com/h2oai/sparkling-water/issues/4188>`__ - Parametrize pipeline scripts to be able to specify different algorithms
   -  `#4175 <https://github.com/h2oai/sparkling-water/issues/4175>`__ - Log chunk layout after the conversion of data to external H2O cluster
   -  `#4994 <https://github.com/h2oai/sparkling-water/issues/4994>`__ - Document GBM Grid Search Pipeline Step
   -  `#4984 <https://github.com/h2oai/sparkling-water/issues/4984>`__ - Remove test artefacts from the sparkling-water assembly
   -  `#4981 <https://github.com/h2oai/sparkling-water/issues/4981>`__ - Add missing import
   -  `#4976 <https://github.com/h2oai/sparkling-water/issues/4976>`__ - Don&#39;t use default value for output dir in external backend, it&#39;s not required
   -  `#4970 <https://github.com/h2oai/sparkling-water/issues/4970>`__ - Upgrade H2O to 3.18.0.5

-  Docs

   -  `#4974 <https://github.com/h2oai/sparkling-water/issues/4974>`__ - Fix link for documentation on DEVEL.md


v2.1.24, v2.2.10 (2018-03-08)
-----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/10/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/10/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/24/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/24/index.html>`__

-  Bug

   -  `#4182 <https://github.com/h2oai/sparkling-water/issues/4182>`__ - Sparkling Water Doc artefact is still missing Scala version
   -  `#4179 <https://github.com/h2oai/sparkling-water/issues/4179>`__ - Fix setting up node network mask on external cluster
   -  `#4178 <https://github.com/h2oai/sparkling-water/issues/4178>`__ - Allow to set LDAP and different security options in external backend as well
   -  `#4174 <https://github.com/h2oai/sparkling-water/issues/4174>`__ - Fix bug in documentation for manual mode of external backend
   -  `#4992 <https://github.com/h2oai/sparkling-water/issues/4992>`__ - Fix tests after enabling the stack-trace collection

-  Improvement

   -  `#4177 <https://github.com/h2oai/sparkling-water/issues/4177>`__ - Document how to use Sparkling Water with LDAP in Sparkling Water docs
   -  `#4176 <https://github.com/h2oai/sparkling-water/issues/4176>`__ - Expose Grid search as Spark pipeline step in the Scala API
   -  `#5001 <https://github.com/h2oai/sparkling-water/issues/5001>`__ - Upgrade to Gradle 4.6
   -  `#4997 <https://github.com/h2oai/sparkling-water/issues/4997>`__ - Collect stack traces on each h2o node as part of log collecting extension
   -  `#4995 <https://github.com/h2oai/sparkling-water/issues/4995>`__ - Upgrade H2O to 3.18.0.3
   -  `#4993 <https://github.com/h2oai/sparkling-water/issues/4993>`__ - Upgrade H2O to 3.18.0.4

-  Docs

   -  `#4996 <https://github.com/h2oai/sparkling-water/issues/4996>`__ - Add &quot;How to&quot; for changing the default H2O port


v2.1.23, v2.2.9 (2018-02-26)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/9/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/9/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/23/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/23/index.html>`__

-  Bug

   -  `#4197 <https://github.com/h2oai/sparkling-water/issues/4197>`__ - Sparkling water doc artefact is missing scala version
   -  `#4193 <https://github.com/h2oai/sparkling-water/issues/4193>`__ - Improve method for downloading H2O logs
   -  `#4192 <https://github.com/h2oai/sparkling-water/issues/4192>`__ - Use new light endpoint introduced in 3.18.0.1
   -  `#4187 <https://github.com/h2oai/sparkling-water/issues/4187>`__ - Make sure we use the unique key names in split method
   -  `#4185 <https://github.com/h2oai/sparkling-water/issues/4185>`__ - Document how to download logs on Databricks cluster
   -  `#4184 <https://github.com/h2oai/sparkling-water/issues/4184>`__ - Expose downloadH2OLogs on H2OContext in PySparkling
   -  `#4183 <https://github.com/h2oai/sparkling-water/issues/4183>`__ - Move spark.ext.h2o.node.network.mask setter to SharedArguments

-  Improvement

   -  `#4218 <https://github.com/h2oai/sparkling-water/issues/4218>`__ - Create Spark Transformer for AutoML
   -  `#4195 <https://github.com/h2oai/sparkling-water/issues/4195>`__ - create an an equvivalent of h2o.download_all_logs in scala
   -  `#4190 <https://github.com/h2oai/sparkling-water/issues/4190>`__ - Upgrade H2O to 3.18.0.2


v2.1.22, v2.2.8 (2018-02-14)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/8/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/8/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/22/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/22/index.html>`__

-  Technical task

   -  `#4268 <https://github.com/h2oai/sparkling-water/issues/4268>`__ - Deliver SW documentation in HTML output

-  Bug

   -  `#4235 <https://github.com/h2oai/sparkling-water/issues/4235>`__ - Fix Typo in documentation
   -  `#4225 <https://github.com/h2oai/sparkling-water/issues/4225>`__ - Make printHadoopDistributions gradle task available again for testing
   -  `#4219 <https://github.com/h2oai/sparkling-water/issues/4219>`__ - Kill the client when one of the h2o nodes went OOM in external mode
   -  `#4214 <https://github.com/h2oai/sparkling-water/issues/4214>`__ - Fix pysparkling.ml import for non-interactive sessions
   -  `#4213 <https://github.com/h2oai/sparkling-water/issues/4213>`__ - parquet import fails on HDP with Spark 2.0 (azure hdi cluster)
   -  `#4212 <https://github.com/h2oai/sparkling-water/issues/4212>`__ - Make sure H2OMojoModel does not required H2OContext to be initialized
   -  `#4211 <https://github.com/h2oai/sparkling-water/issues/4211>`__ - Fix mojo predictions tests
   -  `#4210 <https://github.com/h2oai/sparkling-water/issues/4210>`__ - In PySparkling pipelines, ensure that if users pass integer to double type we handle that correctly for all possible double values
   -  `#4207 <https://github.com/h2oai/sparkling-water/issues/4207>`__ - Write a simple test for parquet import in Sparkling Water
   -  `#4206 <https://github.com/h2oai/sparkling-water/issues/4206>`__ - Add option to H2OModel pipeline step allowing us to convert unknown categoricals to NAs
   -  `#4205 <https://github.com/h2oai/sparkling-water/issues/4205>`__ - Fix driverif configuration on the external backend

-  Improvement

   -  `#4106 <https://github.com/h2oai/sparkling-water/issues/4106>`__ - Verify &amp; Document run of RSparkling on top of Databricks Azure cluster
   -  `#4242 <https://github.com/h2oai/sparkling-water/issues/4242>`__ - Document how to change log location
   -  `#4237 <https://github.com/h2oai/sparkling-water/issues/4237>`__ - H2OContext can&#39;t be initalized on Databricks cloud
   -  `#4234 <https://github.com/h2oai/sparkling-water/issues/4234>`__ - Fix typo in documentation
   -  `#4233 <https://github.com/h2oai/sparkling-water/issues/4233>`__ - Upgrade Gradle to 4.5
   -  `#4232 <https://github.com/h2oai/sparkling-water/issues/4232>`__ - Update docs - SparklyR supports Spark 2.2.1 in the latest release
   -  `#4230 <https://github.com/h2oai/sparkling-water/issues/4230>`__ - Log Sparkling Water version during startup of Sparkling Water
   -  `#4227 <https://github.com/h2oai/sparkling-water/issues/4227>`__ - Allow to set driverIf on external H2O backend
   -  `#4226 <https://github.com/h2oai/sparkling-water/issues/4226>`__ - Fix creation of Extended JAR in gradle task
   -  `#4220 <https://github.com/h2oai/sparkling-water/issues/4220>`__ - Report Yarn App ID of spark application in H2OContext
   -  `#4217 <https://github.com/h2oai/sparkling-water/issues/4217>`__ - Upload generated sphinx documentation to S3
   -  `#4216 <https://github.com/h2oai/sparkling-water/issues/4216>`__ - Update links on the download page to point to the new docs
   -  `#4215 <https://github.com/h2oai/sparkling-water/issues/4215>`__ - Increase memory for JUNIT tests
   -  `#4202 <https://github.com/h2oai/sparkling-water/issues/4202>`__ - Upgrade to Gradle 4.5.1
   -  `#4201 <https://github.com/h2oai/sparkling-water/issues/4201>`__ - Upgrade to H2O 3.18.0.1
   -  `#4200 <https://github.com/h2oai/sparkling-water/issues/4200>`__ - Fix parquet import test on external backend

-  Docs

   -  `#4223 <https://github.com/h2oai/sparkling-water/issues/4223>`__ - Final updates for Sparkling Water html output
   -  `#4222 <https://github.com/h2oai/sparkling-water/issues/4222>`__ - Update &quot;Contributing&quot; section in Sparkling Water


v2.1.21, v2.2.7 (2018-01-18)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/7/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/7/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/21/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/21/index.html>`__

-  Bug

   -  `#5070 <https://github.com/h2oai/sparkling-water/issues/5070>`__ - Remove workaround introduced by #5070 for yarn/cluster mode
   -  `#4161 <https://github.com/h2oai/sparkling-water/issues/4161>`__ - Remove hotfix introduced by [#4161] and implement proper fix
   -  `#4258 <https://github.com/h2oai/sparkling-water/issues/4258>`__ - Remove extra files that got into the repo
   -  `#4254 <https://github.com/h2oai/sparkling-water/issues/4254>`__ - Kill the cluster when a new executors joins in the internal backend
   -  `#4252 <https://github.com/h2oai/sparkling-water/issues/4252>`__ - Generate download link as part of the release notes
   -  `#4251 <https://github.com/h2oai/sparkling-water/issues/4251>`__ - Remove mentions of local-cluster in public docs
   -  `#4250 <https://github.com/h2oai/sparkling-water/issues/4250>`__ - Deprecated call in H2OContextInitDemo
   -  `#4249 <https://github.com/h2oai/sparkling-water/issues/4249>`__ - Fix jenkinsfile for builds again specific h2o branches

-  Improvement

   -  `#4246 <https://github.com/h2oai/sparkling-water/issues/4246>`__ - Update H2O to 3.16.0.4
   -  `#4245 <https://github.com/h2oai/sparkling-water/issues/4245>`__ - Tiny clean up of the release code
   -  `#4241 <https://github.com/h2oai/sparkling-water/issues/4241>`__ - Cleaner release script
   -  `#4240 <https://github.com/h2oai/sparkling-water/issues/4240>`__ - Ensure S3 in release pipeline does depend only on credentials provided from Jenkins
   -  `#4239 <https://github.com/h2oai/sparkling-water/issues/4239>`__ - Separate releasing on Github and Publishing artifacts


v2.1.20, v2.2.6 (2018-01-03)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/6/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/6/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/20/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/20/index.html>`__

-  Bug

   -  `#4085 <https://github.com/h2oai/sparkling-water/issues/4085>`__ - [PySparkling] calling as_spark_frame for the second time results in exception
   -  `#4082 <https://github.com/h2oai/sparkling-water/issues/4082>`__ - Fix ham or spam flow to reflect latest changes in pipelines
   -  `#4081 <https://github.com/h2oai/sparkling-water/issues/4081>`__ - Ensure that we do not access RDDs in pipelines ( to unblock the deployment)
   -  `#4274 <https://github.com/h2oai/sparkling-water/issues/4274>`__ - Fix incosistencies in ham or spam examples between scala and python
   -  `#4272 <https://github.com/h2oai/sparkling-water/issues/4272>`__ - Fix ham or spam pipeline tests
   -  `#4271 <https://github.com/h2oai/sparkling-water/issues/4271>`__ - Fix ham or spam tests for deeplearning pipeline
   -  `#4259 <https://github.com/h2oai/sparkling-water/issues/4259>`__ - Use always correct Spark version on the R download page

-  Improvement

   -  `#4104 <https://github.com/h2oai/sparkling-water/issues/4104>`__ - Measure time of conversions to H2OFrame in debug mode
   -  `#4100 <https://github.com/h2oai/sparkling-water/issues/4100>`__ - Port all arguments available to Scala ML to PySparkling ML
   -  `#4095 <https://github.com/h2oai/sparkling-water/issues/4095>`__ - Support for exporting mojo to hdfs
   -  `#4080 <https://github.com/h2oai/sparkling-water/issues/4080>`__ - Dump full spark configuration during H2OContext.getOrCreate into DEBUG
   -  `#4077 <https://github.com/h2oai/sparkling-water/issues/4077>`__ - Fix wrong instruction at PySparkling download page
   -  `#4283 <https://github.com/h2oai/sparkling-water/issues/4283>`__ - Create new DataFrame with new schema when it actually contain any dot in names
   -  `#4282 <https://github.com/h2oai/sparkling-water/issues/4282>`__ - Port release script into the sw repo
   -  `#4281 <https://github.com/h2oai/sparkling-water/issues/4281>`__ - Use persist layer for exportPOJOModel
   -  `#4280 <https://github.com/h2oai/sparkling-water/issues/4280>`__ - export H2OMOJOMOdel.createFromMOJO to pysparkling
   -  `#4278 <https://github.com/h2oai/sparkling-water/issues/4278>`__ - Create test for mojo predictions in PySparkling
   -  `#4277 <https://github.com/h2oai/sparkling-water/issues/4277>`__ - Add tests for H2ODeeplearning in Scala and Python and Fix potential problems
   -  `#4276 <https://github.com/h2oai/sparkling-water/issues/4276>`__ - Log spark configuration to INFO level
   -  `#4270 <https://github.com/h2oai/sparkling-water/issues/4270>`__ - Upgrade Gradle to 4.4.1
   -  `#4264 <https://github.com/h2oai/sparkling-water/issues/4264>`__ - Upgrade ShadowJar to 2.0.2


v2.1.19, v2.2.5 (2017-12-11)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/5/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/19/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/19/index.html>`__

-  Bug

   -  `#4097 <https://github.com/h2oai/sparkling-water/issues/4097>`__ - pysparkling.__version__ returns incorrectly 'SUBST_PROJECT_VERSION'
   -  `#4096 <https://github.com/h2oai/sparkling-water/issues/4096>`__ - PySparkling fails on python 3.6 because long time does not exist in python 3.6
   -  `#4091 <https://github.com/h2oai/sparkling-water/issues/4091>`__ - PySParkling failing on Python3.6
   -  `#4088 <https://github.com/h2oai/sparkling-water/issues/4088>`__ - Python build does not support H2O_PYTHON_WHEEL when building against h2o older then 3.16.0.1
   -  `#4084 <https://github.com/h2oai/sparkling-water/issues/4084>`__ - PySparkling fails when installed from pypi

-  Improvement

   -  `#4086 <https://github.com/h2oai/sparkling-water/issues/4086>`__ - Upgrade Gradle to 4.4


v2.1.18, v2.2.4 (2017-12-01)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/4/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/18/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/18/index.html>`__

-  Bug

   -  `#4110 <https://github.com/h2oai/sparkling-water/issues/4110>`__ - conversion of sparse data DataFrame to H2OFrame is slow
   -  `#4092 <https://github.com/h2oai/sparkling-water/issues/4092>`__ - Fix obtaining version from bundled h2o inside pysparkling

-  Improvement

   -  `#4099 <https://github.com/h2oai/sparkling-water/issues/4099>`__ - Append dynamic allocation option into SW tuning documentation.
   -  `#4094 <https://github.com/h2oai/sparkling-water/issues/4094>`__ - Integration with H2O 3.16.0.2


v2.1.17, v2.2.3 (2017-11-25)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/3/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/17/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/17/index.html>`__

-  Bug

   -  `#5025 <https://github.com/h2oai/sparkling-water/issues/5025>`__ - H2OConfTest Python test blocks test run
   -  `#4027 <https://github.com/h2oai/sparkling-water/issues/4027>`__ - BinaryType handling is not implemented in SparkDataFrameConverter
   -  `#3993 <https://github.com/h2oai/sparkling-water/issues/3993>`__ - asH2OFrame gives error if column names have DOT in it
   -  `#4165 <https://github.com/h2oai/sparkling-water/issues/4165>`__ - Don't use md5skip in external mode
   -  `#4143 <https://github.com/h2oai/sparkling-water/issues/4143>`__ - pysparkling: h2o on exit does not shut down cleanly
   -  `#4140 <https://github.com/h2oai/sparkling-water/issues/4140>`__ - Additional fix for [#4140]
   -  `#4139 <https://github.com/h2oai/sparkling-water/issues/4139>`__ - Minor Gradle build improvements and fixes
   -  `#4137 <https://github.com/h2oai/sparkling-water/issues/4137>`__ - Incorrect comment in hamOrSpamMojo pipeline
   -  `#4136 <https://github.com/h2oai/sparkling-water/issues/4136>`__ - Cleanup pysparkling test infrastructure
   -  `#4135 <https://github.com/h2oai/sparkling-water/issues/4135>`__ - Fix conditions in jenkins file
   -  `#4132 <https://github.com/h2oai/sparkling-water/issues/4132>`__ - Fix composite build in Jenkins
   -  `#4131 <https://github.com/h2oai/sparkling-water/issues/4131>`__ - Fix H2OConf test on external cluster
   -  `#4130 <https://github.com/h2oai/sparkling-water/issues/4130>`__ - Opening Chicago Crime Demo Notebook errors on the first opening
   -  `#4128 <https://github.com/h2oai/sparkling-water/issues/4128>`__ - Create extended directory automatically
   -  `#4124 <https://github.com/h2oai/sparkling-water/issues/4124>`__ - Fix links in README
   -  `#4123 <https://github.com/h2oai/sparkling-water/issues/4123>`__ - Wrap stages in try finally in jenkins file
   -  `#4120 <https://github.com/h2oai/sparkling-water/issues/4120>`__ - Properly pass all parameters to algorithm
   -  `#4119 <https://github.com/h2oai/sparkling-water/issues/4119>`__ - H2Conf cannot be initialized on windows
   -  `#4118 <https://github.com/h2oai/sparkling-water/issues/4118>`__ - Gradle ml submodule reports success even though tests fail
   -  `#4117 <https://github.com/h2oai/sparkling-water/issues/4117>`__ - Fix ML tests

-  New Feature

   -  `#4007 <https://github.com/h2oai/sparkling-water/issues/4007>`__ - Introduce SW Models into Spark python pipelines

-  Task

   -  `#4103 <https://github.com/h2oai/sparkling-water/issues/4103>`__ - Upgrade H2O dependency to 3.16.0.1


-  Improvement

   -  `#5027 <https://github.com/h2oai/sparkling-water/issues/5027>`__ - Keep H2O version inside sparklin-water-core.jar and provide utility to query it
   -  `#3914 <https://github.com/h2oai/sparkling-water/issues/3914>`__ - Shell scripts miss-leading error message
   -  `#4022 <https://github.com/h2oai/sparkling-water/issues/4022>`__ - Provides Sparkling Water Spark Uber package which can be used in `--packages`
   -  `#4142 <https://github.com/h2oai/sparkling-water/issues/4142>`__ - Stop previous jobs in jenkins in case of PR
   -  `#4141 <https://github.com/h2oai/sparkling-water/issues/4141>`__ - In PySparkling, getOrCreate(spark) still incorrectly complains that we should use spark session
   -  `#4129 <https://github.com/h2oai/sparkling-water/issues/4129>`__ - Upgrade to Gradle 4.3
   -  `#4127 <https://github.com/h2oai/sparkling-water/issues/4127>`__ - Add the custom commit status for internal and external pipelines
   -  `#4126 <https://github.com/h2oai/sparkling-water/issues/4126>`__ - [ML] Remove some duplicities, enable mojo for deep learning
   -  `#4122 <https://github.com/h2oai/sparkling-water/issues/4122>`__ - Replace deprecated method call in ChicagoCrime python example
   -  `#4121 <https://github.com/h2oai/sparkling-water/issues/4121>`__ - Repl doesn't require H2O dependencies to compile
   -  `#4116 <https://github.com/h2oai/sparkling-water/issues/4116>`__ - Minor build improvements
   -  `#4109 <https://github.com/h2oai/sparkling-water/issues/4109>`__ - Upgrade Gradle to 4.3.1
   -  `#4107 <https://github.com/h2oai/sparkling-water/issues/4107>`__ - addFiles doesn't accept sparkSession
   -  `#4102 <https://github.com/h2oai/sparkling-water/issues/4102>`__ - Change default client mode to INFO, let user to change it at runtime


v2.1.16, v2.2.2 (2017-10-23)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/2/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/16/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/16/index.html>`__

-  Bug

   -  `#4157 <https://github.com/h2oai/sparkling-water/issues/4157>`__ - Fix documentation issue in PySparkling
   -  `#4154 <https://github.com/h2oai/sparkling-water/issues/4154>`__ - Increase default value for client connection retry timeout in
   -  `#4152 <https://github.com/h2oai/sparkling-water/issues/4152>`__ - SW documentation for nthreads is inconsistent with code
   -  `#4151 <https://github.com/h2oai/sparkling-water/issues/4151>`__ - Fix reporting artefacts in Jenkins and remove use of h2o-3-shared-lib
   -  `#4148 <https://github.com/h2oai/sparkling-water/issues/4148>`__ - Clean test workspace in jenkins
   -  `#4147 <https://github.com/h2oai/sparkling-water/issues/4147>`__ - Fix creation of extended jar in jenkins
   -  `#4145 <https://github.com/h2oai/sparkling-water/issues/4145>`__ - Fix failing tests on external backend
   -  `#4144 <https://github.com/h2oai/sparkling-water/issues/4144>`__ - Remove obsolete and failing idea configuration
   -  `#4153 <https://github.com/h2oai/sparkling-water/issues/4153>`__ - GLM fails to build model when weights are specified

-  Improvement

   -  `#4155 <https://github.com/h2oai/sparkling-water/issues/4155>`__ - Create 2 jenkins files ( for internal and external backend ) backed by configurable pipeline
   -  `#4150 <https://github.com/h2oai/sparkling-water/issues/4150>`__ - Disable web on external H2O nodes in external cluster mode
   -  `#4149 <https://github.com/h2oai/sparkling-water/issues/4149>`__ - In external cluster mode, print also YARN job ID of the external cluster once context is available
   -  `#4146 <https://github.com/h2oai/sparkling-water/issues/4146>`__ - Upgrade H2O to 3.14.0.7
   -  `#4159 <https://github.com/h2oai/sparkling-water/issues/4159>`__ - Improve handling of sparse vectors in internal cluster


v2.1.15, v2.2.1 (2017-10-10)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/1/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/15/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/15/index.html>`__

-  Bug

   -  `#3911 <https://github.com/h2oai/sparkling-water/issues/3911>`__ - Tests of External Cluster mode fails
   -  `#4010 <https://github.com/h2oai/sparkling-water/issues/4010>`__ - External cluster improperly convert RDD[ml.linalg.Vector]
   -  `#4003 <https://github.com/h2oai/sparkling-water/issues/4003>`__ - Don't use GPU nodes for sparkling water testing in Jenkins
   -  `#4002 <https://github.com/h2oai/sparkling-water/issues/4002>`__ - Add missing when clause to scripts test stage in Jenkinsfile
   -  `#4001 <https://github.com/h2oai/sparkling-water/issues/4001>`__ - Use dX cluster for Jenkins testing
   -  `#3999 <https://github.com/h2oai/sparkling-water/issues/3999>`__ - Code defect in Scala example
   -  `#3997 <https://github.com/h2oai/sparkling-water/issues/3997>`__ - Use code which is compatible between Scala 2.10 and 2.11
   -  `#3996 <https://github.com/h2oai/sparkling-water/issues/3996>`__ - Make auto mode in external cluster default for tests in jenkins
   -  `#3994 <https://github.com/h2oai/sparkling-water/issues/3994>`__ - Ensure that all tests run on both, internal and external backends
   -  `#3992 <https://github.com/h2oai/sparkling-water/issues/3992>`__ - Allow to test sparkling water against specific h2o branch
   -  `#3991 <https://github.com/h2oai/sparkling-water/issues/3991>`__ - Update Gradle to 4.2RC2
   -  `#3990 <https://github.com/h2oai/sparkling-water/issues/3990>`__ - Fix problem in Jenkinsfile where H2O_HOME has higher priority then H2O_PYTHON_WHEEL
   -  `#3989 <https://github.com/h2oai/sparkling-water/issues/3989>`__ - Fix PySparkling issue when running multiple times on the same node
   -  `#4171 <https://github.com/h2oai/sparkling-water/issues/4171>`__ - Model training hangs in SW
   -  `#4170 <https://github.com/h2oai/sparkling-water/issues/4170>`__ - sw does not support parquet import
   -  `#4160 <https://github.com/h2oai/sparkling-water/issues/4160>`__ - Fix documentation bug

-  New Feature

   -  `#4006 <https://github.com/h2oai/sparkling-water/issues/4006>`__ - Fix typo in documentation
   -  `#4005 <https://github.com/h2oai/sparkling-water/issues/4005>`__ - Use linux label to determine which nodes are used for Jenkins testing
   -  `#3995 <https://github.com/h2oai/sparkling-water/issues/3995>`__ - In external cluster, remove notification file at the end. This affects nothing, it is just cleanup.

-  Improvement

   -  `#4169 <https://github.com/h2oai/sparkling-water/issues/4169>`__ - Upgrade Gradle to 4.2
   -  `#4168 <https://github.com/h2oai/sparkling-water/issues/4168>`__ - Improve exception in ExternalH2OBackend
   -  `#4167 <https://github.com/h2oai/sparkling-water/issues/4167>`__ - Stop H2O in afterAll in tests
   -  `#4166 <https://github.com/h2oai/sparkling-water/issues/4166>`__ - Add sw version to name of h2odriver obtained using get-extended-h2o script
   -  `#4163 <https://github.com/h2oai/sparkling-water/issues/4163>`__ - Upgrade gradle to 4.2.1
   -  `#4162 <https://github.com/h2oai/sparkling-water/issues/4162>`__ - Upgrade H2O to 3.14.0.6


v2.1.14, v2.2.0 (2017-08-23)
----------------------------
Downloads:

   - for Spark 2.2: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.2/0/index.html>`__
   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/14/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/14/index.html>`__

-  Bug

   -  `#4076 <https://github.com/h2oai/sparkling-water/issues/4076>`__ - Support Sparse Data during spark-h2o conversions
   -  `#4016 <https://github.com/h2oai/sparkling-water/issues/4016>`__ - The link `Demo Example from Git` is broken on the download page

-  New Feature

   -  `#4044 <https://github.com/h2oai/sparkling-water/issues/4044>`__ - MOJO for Spark SVM

-  Improvement

   -  `#4012 <https://github.com/h2oai/sparkling-water/issues/4012>`__ - Upgrade H2O to 3.14.0.2
   -  `#3939 <https://github.com/h2oai/sparkling-water/issues/3939>`__ - bin/sparkling-shell should fail if assembly `jar` file does not exist
   -  `#4054 <https://github.com/h2oai/sparkling-water/issues/4054>`__ - Use mojo in pipelines if possible, remove H2OPipeline and OneTimeTransformers
   -  `#4014 <https://github.com/h2oai/sparkling-water/issues/4014>`__ - Make JenkinsFile up-to-date with sparkling_yarn_branch
   -  `#4013 <https://github.com/h2oai/sparkling-water/issues/4013>`__ - Upgrade to Gradle 4.1


v2.1.13 (2017-08-02)
--------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/13/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/13/index.html>`__

-  Bug

   -  `#4025 <https://github.com/h2oai/sparkling-water/issues/4025>`__ - Security Bug when using Security.enableSSL(spark)
   -  `#4021 <https://github.com/h2oai/sparkling-water/issues/4021>`__ - Travis build is failing on missing OracleJdk7

-  Improvement

   -  `#3978 <https://github.com/h2oai/sparkling-water/issues/3978>`__ - Include H2O R client distribution in Sparkling Water binary
   -  `#4026 <https://github.com/h2oai/sparkling-water/issues/4026>`__ - Warehouse dir does not have to be set in tests on Spark from 2.1+
   -  `#4020 <https://github.com/h2oai/sparkling-water/issues/4020>`__ - Documentation for the backends should mention get-extended-h2o.sh instead of manual jar extending
   -  `#4019 <https://github.com/h2oai/sparkling-water/issues/4019>`__ - Upgrade to Gradle 4.0.2
   -  `#4018 <https://github.com/h2oai/sparkling-water/issues/4018>`__ - More robust get-extended-h2o.sh
   -  `#4017 <https://github.com/h2oai/sparkling-water/issues/4017>`__ - Add back DEVEL.md and CHANGELOG.md and redirect to new versions


v2.1.12 (2017-07-17)
--------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/12/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/12/index.html>`__

-  Improvement

   -  `#4036 <https://github.com/h2oai/sparkling-water/issues/4036>`__ - Upgrade Gradle to 4.0.1
   -  `#4035 <https://github.com/h2oai/sparkling-water/issues/4035>`__ - Increase default value for Write and Read confirmation timeout
   -  `#4034 <https://github.com/h2oai/sparkling-water/issues/4034>`__ - Remove dead code and deprecation warning in tests
   -  `#4033 <https://github.com/h2oai/sparkling-water/issues/4033>`__ - Enforce Scala Style rules
   -  `#4032 <https://github.com/h2oai/sparkling-water/issues/4032>`__ - Remove hard dependency on RequestServer by using RestApiContext
   -  `#4030 <https://github.com/h2oai/sparkling-water/issues/4030>`__ - Remove ignored empty "H2OFrame[Time] to DataFrame[TimeStamp]" test
   -  `#4028 <https://github.com/h2oai/sparkling-water/issues/4028>`__ - Upgrade H2O to 3.10.5.4


v2.1.11 (2017-07-12)
--------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/11/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/11/index.html>`__

-  Bug

   -  `#3927 <https://github.com/h2oai/sparkling-water/issues/3927>`__ - Make scala H2OConf consistent and allow to set and get all propertties

-  Improvement

   -  `#4040 <https://github.com/h2oai/sparkling-water/issues/4040>`__ - Update instructions for a new PYPI.org
   -  `#4037 <https://github.com/h2oai/sparkling-water/issues/4037>`__ - Upgrade H2O to 3.10.5.3


v2.1.10 (2017-06-29)
--------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/10/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/10/index.html>`__

-  Bug

   -  `#4056 <https://github.com/h2oai/sparkling-water/issues/4056>`__ - Remove accidentally added kerb.conf file
   -  `#4055 <https://github.com/h2oai/sparkling-water/issues/4055>`__ - Allow to pask sparkSession to Security.enableSSL and deprecate sparkContext
   -  `#4051 <https://github.com/h2oai/sparkling-water/issues/4051>`__ - Use deprecated HTTPClient as some CDH versions does not have the new method
   -  `#4050 <https://github.com/h2oai/sparkling-water/issues/4050>`__ - Handle duke library in case it's loaded using --packages
   -  `#4046 <https://github.com/h2oai/sparkling-water/issues/4046>`__ - Fix CHANGELOG location in make-dist.sh

-  Improvement

   -  `#4068 <https://github.com/h2oai/sparkling-water/issues/4068>`__ - Clean up windows scripts
   -  `#4059 <https://github.com/h2oai/sparkling-water/issues/4059>`__ - Separate Devel.md into multiple rst files
   -  `#4053 <https://github.com/h2oai/sparkling-water/issues/4053>`__ - Convert to rst README in gradle dir
   -  `#4052 <https://github.com/h2oai/sparkling-water/issues/4052>`__ - Upgrade to gradle 4.0
   -  `#4048 <https://github.com/h2oai/sparkling-water/issues/4048>`__ - Upgrade H2O to 3.10.5.2
   -  `#4045 <https://github.com/h2oai/sparkling-water/issues/4045>`__ - Bring back publishToMavenLocal task
   -  `#4043 <https://github.com/h2oai/sparkling-water/issues/4043>`__ - Updates to change log location
   -  `#4042 <https://github.com/h2oai/sparkling-water/issues/4042>`__ - Make rel-2.1 changelog consistent and also rst


v2.1.9 (2017-06-15)
-------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/9/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/9/index.html>`__

-  Technical task

   -  `#5132 <https://github.com/h2oai/sparkling-water/issues/5132>`__ - In PySparkling for spark 2.0 document how to build the package

-  Bug

   -  `#3886 <https://github.com/h2oai/sparkling-water/issues/3886>`__ - Add missing jar into the assembly
   -  `#4075 <https://github.com/h2oai/sparkling-water/issues/4075>`__ - Fix instructions on the download site
   -  `#4072 <https://github.com/h2oai/sparkling-water/issues/4072>`__ - Use size method to get attr num
   -  `#4071 <https://github.com/h2oai/sparkling-water/issues/4071>`__ - Replace sparkSession with spark in backends documentation
   -  `#4069 <https://github.com/h2oai/sparkling-water/issues/4069>`__ - Make shell scripts safe
   -  `#4066 <https://github.com/h2oai/sparkling-water/issues/4066>`__ - Update PySparkling run-time dependencies
   -  `#4064 <https://github.com/h2oai/sparkling-water/issues/4064>`__ - Fix wrong getters and setters in pysparkling
   -  `#4058 <https://github.com/h2oai/sparkling-water/issues/4058>`__ - Fix typo in the FAQ documentation
   -  `#4057 <https://github.com/h2oai/sparkling-water/issues/4057>`__ - Fix make-dist

-  New Feature

   -  `#4070 <https://github.com/h2oai/sparkling-water/issues/4070>`__ - Replace the remaining references to egg files

-  Improvement

   -  `#5315 <https://github.com/h2oai/sparkling-water/issues/5315>`__ - Append tab on Sparkling Water download page - how to use Sparkling Water package
   -  `#5230 <https://github.com/h2oai/sparkling-water/issues/5230>`__ - Update FAQ with information about hive metastore location
   -  `#5229 <https://github.com/h2oai/sparkling-water/issues/5229>`__ - Sparkling Water Tunning doc: add heartbeat dcoumentation
   -  `#5034 <https://github.com/h2oai/sparkling-water/issues/5034>`__ - Please report Application Type to Yarn Resource Manager
   -  `#5005 <https://github.com/h2oai/sparkling-water/issues/5005>`__ - Improve structure of SW README
   -  `#3908 <https://github.com/h2oai/sparkling-water/issues/3908>`__ - Allow to download sparkling water logs from the spark UI
   -  `#3890 <https://github.com/h2oai/sparkling-water/issues/3890>`__ - Remove references to Spark 1.5, 1.4 ( as it's old ) in README.rst and other docs
   -  `#3887 <https://github.com/h2oai/sparkling-water/issues/3887>`__ - Upgrade H2O to 3.10.5.1
   -  `#4073 <https://github.com/h2oai/sparkling-water/issues/4073>`__ - Add missing spaces after "," in H2OContextImplicits
   -  `#4065 <https://github.com/h2oai/sparkling-water/issues/4065>`__ - Allow to configure flow dir location in SW
   -  `#4062 <https://github.com/h2oai/sparkling-water/issues/4062>`__ - Extract sparkling water configuration to extra doc in rst format
   -  `#4060 <https://github.com/h2oai/sparkling-water/issues/4060>`__ - Mark tensorflow demo as experimental


v2.1.8 (2017-05-25)
-------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/8/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/8/index.html>`__

-  Bug

   -  `#5080 <https://github.com/h2oai/sparkling-water/issues/5080>`__ - Cannot run build in parallel because of Python module
   -  `#5009 <https://github.com/h2oai/sparkling-water/issues/5009>`__ - Wrong documentation of PyPi h2o_pysparkling_2.0 package
   -  `#3904 <https://github.com/h2oai/sparkling-water/issues/3904>`__ - pysparkling: adding a column to a data frame does not work when parse the original frame in spark
   -  `#3903 <https://github.com/h2oai/sparkling-water/issues/3903>`__ - Allow to pass additional arguments to run-python-script.sh
   -  `#3898 <https://github.com/h2oai/sparkling-water/issues/3898>`__ - Fix getting of sparkling water jar in pysparkling
   -  `#3897 <https://github.com/h2oai/sparkling-water/issues/3897>`__ - Don't call atexit in case of pysparkling in cluster deploy mode
   -  `#3896 <https://github.com/h2oai/sparkling-water/issues/3896>`__ - store h2o logs int unique directories
   -  `#3895 <https://github.com/h2oai/sparkling-water/issues/3895>`__ - handle interrupted exception in H2ORuntimeInfoUIThread
   -  `#5010 <https://github.com/h2oai/sparkling-water/issues/5010>`__ - Cannot install pysparkling from PyPi

-  Improvement

   -  `#3889 <https://github.com/h2oai/sparkling-water/issues/3889>`__ - Remove information from README.pst that pip cannot be used
   -  `#5004 <https://github.com/h2oai/sparkling-water/issues/5004>`__ - Support Python 3 distribution
   -  `#3954 <https://github.com/h2oai/sparkling-water/issues/3954>`__ - Define Jenkins pipeline via Jenkinsfile
   -  `#3901 <https://github.com/h2oai/sparkling-water/issues/3901>`__ - Add change logs link to the sw download page
   -  `#3899 <https://github.com/h2oai/sparkling-water/issues/3899>`__ - Upgrade shadow jar plugin to 2.0.0
   -  `#3894 <https://github.com/h2oai/sparkling-water/issues/3894>`__ - Sparkling Water cluster name should contain spark app id instead of random number
   -  `#3893 <https://github.com/h2oai/sparkling-water/issues/3893>`__ - Replace deprecated DefaultHTTPClient in AnnouncementService
   -  `#3892 <https://github.com/h2oai/sparkling-water/issues/3892>`__ - Get array size from metadata in case of ml.lilang.VectorUDT
   -  `#3891 <https://github.com/h2oai/sparkling-water/issues/3891>`__ - Upgrade H2O version to 3.10.4.8


v2.1.7 (2017-05-10)
-------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/7/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/7/index.html>`__

-  Bug

   -  `#3905 <https://github.com/h2oai/sparkling-water/issues/3905>`__ - Different cluster name between client and h2o nodes in case of external cluster


v2.1.6 (2017-05-09)
-------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/6/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/6/index.html>`__

-  Improvement

   -  `#3910 <https://github.com/h2oai/sparkling-water/issues/3910>`__ - Add SW tab in Spark History Server
   -  `#3907 <https://github.com/h2oai/sparkling-water/issues/3907>`__ - Upgrade H2O dependency to 3.10.4.7


v2.1.5 (2017-04-27)
-------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/5/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/5/index.html>`__

-  Bug

   -  `#3913 <https://github.com/h2oai/sparkling-water/issues/3913>`__ - Externar cluster: Job is reporting exit status as FAILED even all mappers return 0

-  Improvement

   -  `#3912 <https://github.com/h2oai/sparkling-water/issues/3912>`__ - Upgrade H2O dependency to 3.10.4.6


v2.1.4 (2017-04-20)
-------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/4/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/4/index.html>`__

-  Bug

   -  `#5276 <https://github.com/h2oai/sparkling-water/issues/5276>`__ - Add pysparkling instruction to download page
   -  `#3968 <https://github.com/h2oai/sparkling-water/issues/3968>`__ - Properexit status handling of external cluster
   -  `#3936 <https://github.com/h2oai/sparkling-water/issues/3936>`__ - Usetimeout for read/write confirmation in external cluster mode
   -  `#3934 <https://github.com/h2oai/sparkling-water/issues/3934>`__ - Fix stopping of H2OContext in case of running standalone application
   -  `#3933 <https://github.com/h2oai/sparkling-water/issues/3933>`__ - Add configuration property to external backend allowing to specify the maximal timeout the cloud will wait for watchdog client to connect
   -  `#3929 <https://github.com/h2oai/sparkling-water/issues/3929>`__ - Use correct quote in backend documentation
   -  `#3926 <https://github.com/h2oai/sparkling-water/issues/3926>`__ - Use kwargs for h2o.connect in pysparkling
   -  `#3925 <https://github.com/h2oai/sparkling-water/issues/3925>`__ - Fix stopping of python tests
   -  `#3924 <https://github.com/h2oai/sparkling-water/issues/3924>`__ - Honor --core Spark settings in H2O executors

-  Improvement

   -  `#5112 <https://github.com/h2oai/sparkling-water/issues/5112>`__ - Sparkling Water download page is missing PySParkling/RSparkling info
   -  `#3930 <https://github.com/h2oai/sparkling-water/issues/3930>`__ - Upgrade H2O dependency to 3.10.4.4
   -  `#3928 <https://github.com/h2oai/sparkling-water/issues/3928>`__ - Download page should list available jars for external cluster.
   -  `#3923 <https://github.com/h2oai/sparkling-water/issues/3923>`__ - Migrate Pysparkling tests and examples to SparkSession
   -  `#3922 <https://github.com/h2oai/sparkling-water/issues/3922>`__ - Upgrade H2O dependency to 3.10.4.5


v2.1.3 (2017-04-7)
------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/3/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/3/index.html>`__

-  Bug

   -  `#5011 <https://github.com/h2oai/sparkling-water/issues/5011>`__ - as_factor() 'corrupts' dataframe if it fails
   -  `#3979 <https://github.com/h2oai/sparkling-water/issues/3979>`__ - Kerberos for SW not loading JAAS module
   -  `#3969 <https://github.com/h2oai/sparkling-water/issues/3969>`__ - Repl session not set on scala 2.11
   -  `#3965 <https://github.com/h2oai/sparkling-water/issues/3965>`__ - bin/pysparkling.cmd is missing
   -  `#3963 <https://github.com/h2oai/sparkling-water/issues/3963>`__ - Fix MarkDown syntax
   -  `#3962 <https://github.com/h2oai/sparkling-water/issues/3962>`__ - Run negative test for PUBDEV-3808 multiple times to observe failure
   -  `#3959 <https://github.com/h2oai/sparkling-water/issues/3959>`__ - Documentation fix in external cluster manual
   -  `#3958 <https://github.com/h2oai/sparkling-water/issues/3958>`__ - Tests for DecimalType and DataType fail on external backend
   -  `#3957 <https://github.com/h2oai/sparkling-water/issues/3957>`__ - Implement stopping of external H2O cluster in external backend mode
   -  `#3951 <https://github.com/h2oai/sparkling-water/issues/3951>`__ - Update PySparkling README with info about #3951 and using SW from Pypi
   -  `#3949 <https://github.com/h2oai/sparkling-water/issues/3949>`__ - Fix residual plot R code generator
   -  `#3948 <https://github.com/h2oai/sparkling-water/issues/3948>`__ - SW REPL cannot be used in combination with Spark Dataset
   -  `#3947 <https://github.com/h2oai/sparkling-water/issues/3947>`__ - Fix typo in setClientIp method
   -  `#3946 <https://github.com/h2oai/sparkling-water/issues/3946>`__ - Stop h2o when running inside standalone pysparkling job
   -  `#3945 <https://github.com/h2oai/sparkling-water/issues/3945>`__ - Extending h2o jar from SW doesn't work when the jar is already downloaded
   -  `#3942 <https://github.com/h2oai/sparkling-water/issues/3942>`__ - Python in gradle is using wrong python - it doesn't respect the PATH variable
   -  `#3941 <https://github.com/h2oai/sparkling-water/issues/3941>`__ - Allow to specify timeout for h2o cloud up in external backend mode
   -  `#3940 <https://github.com/h2oai/sparkling-water/issues/3940>`__ - Allow to specify log level to external h2o cluster
   -  `#3938 <https://github.com/h2oai/sparkling-water/issues/3938>`__ - Create setter in pysparkling conf for h2o client log level
   -  `#3937 <https://github.com/h2oai/sparkling-water/issues/3937>`__ - Better error message covering the most often case when cluster info file doesn't exist

-  Improvement

   -  `#5047 <https://github.com/h2oai/sparkling-water/issues/5047>`__ - H2OConf remove nulls and make it more Scala-like
   -  `#3966 <https://github.com/h2oai/sparkling-water/issues/3966>`__ - Add task to Gradle build which prints all available Hadoop distributions for the corresponding h2o
   -  `#3952 <https://github.com/h2oai/sparkling-water/issues/3952>`__ - Upgrade of H2O dependency to 3.10.4.3


v2.1.2 (2017-03-20)
-------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/2/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/2/index.html>`__

-  Bug

   -  `#3972 <https://github.com/h2oai/sparkling-water/issues/3972>`__ - Flow is not available in Sparkling Water
   -  `#3971 <https://github.com/h2oai/sparkling-water/issues/3971>`__ - PySparkling does not work

-  Improvement

   -  `#3988 <https://github.com/h2oai/sparkling-water/issues/3988>`__ - Use Spark public DNS if available to report Flow UI


v2.1.1 (2017-03-18)
-------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/1/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/1/index.html>`__

-  Bug

   -  `#5037 <https://github.com/h2oai/sparkling-water/issues/5037>`__ - Intermittent failure in creating H2O cloud
   -  `#5024 <https://github.com/h2oai/sparkling-water/issues/5024>`__ - composite function fail when inner cbind()
   -  `#5003 <https://github.com/h2oai/sparkling-water/issues/5003>`__ - Environment detection does not work with Spark2.1
   -  `#3985 <https://github.com/h2oai/sparkling-water/issues/3985>`__ - Cannot start Sparkling Water at HDP Yarn cluster
   -  `#3983 <https://github.com/h2oai/sparkling-water/issues/3983>`__ - Sparkling Shell scripts for Windows do not work
   -  `#3982 <https://github.com/h2oai/sparkling-water/issues/3982>`__ - Fix command line environment for Windows
   -  `#3976 <https://github.com/h2oai/sparkling-water/issues/3976>`__ - PySparkling in Zeppelin environment using wrong class loader

-  Improvement

   -  `#5012 <https://github.com/h2oai/sparkling-water/issues/5012>`__ - ApplicationMaster info in Yarn for external cluster
   -  `#5008 <https://github.com/h2oai/sparkling-water/issues/5008>`__ - Use ``h2o.connect`` in PySpark to connect to H2O cluster
   -  `#3987 <https://github.com/h2oai/sparkling-water/issues/3987>`__ - Create configuration manual for External cluster
   -  `#3977 <https://github.com/h2oai/sparkling-water/issues/3977>`__ - Improve documentation for spark.ext.h2o.fail.on.unsupported.spark.param
   -  `#3973 <https://github.com/h2oai/sparkling-water/issues/3973>`__ - Upgrade H2O dependency to 3.10.4.2


v2.1.0 (2017-03-02)
-------------------
Downloads:

   - for Spark 2.1: `http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/0/index.html <http://h2o-release.s3.amazonaws.com/sparkling-water/rel-2.1/0/index.html>`__

-  Bug

   -  `#5014 <https://github.com/h2oai/sparkling-water/issues/5014>`__ - Security.enableSSL does not work

-  Improvement

   -  `#5042 <https://github.com/h2oai/sparkling-water/issues/5042>`__ - Support Spark 2.1.0
   -  `#5020 <https://github.com/h2oai/sparkling-water/issues/5020>`__ - Implement a generic announcement mechanism
   -  `#5019 <https://github.com/h2oai/sparkling-water/issues/5019>`__ - Add support to Spark 2.1 in Sparkling Water
   -  `#5018 <https://github.com/h2oai/sparkling-water/issues/5018>`__ - Enrich Spark UI with Sparkling Water specific tab
