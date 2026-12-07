/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.h2o.sparkling.ml

import java.io.File
import java.nio.charset.StandardCharsets

import ai.h2o.sparkling.{H2OConf, H2OContext}
import ai.h2o.sparkling.ml.MLFixtures._
import org.apache.commons.io.FileUtils
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StringType

import scala.util.Properties

/**
  * Writes [[MLFixtures]] from scratch: `./gradlew :sparkling-water-ml:generateMLFixtures`.
  *
  * The fixtures are frozen once committed; regenerate only to add fixtures, and only with the build the fixture set is
  * named after. Each run deletes [[MLFixtures.Root]] first, so a rerun or a rerun after a crash ends in the same layout
  * (uids, timestamps and trained models differ between runs). Expected predictions come from the fitted pipeline in
  * memory, never from a reloaded copy, so the load suite catches anything that saving loses.
  */
object MLFixtureGenerator {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName(getClass.getSimpleName)
      .config("spark.driver.memory", "2G")
      .config("spark.ext.h2o.repl.enabled", "false")
      // Every trained model records the H2O cluster in its details (reproducibility information): keep the
      // generating machine out of the committed fixtures.
      .config("spark.ext.h2o.cloud.name", "sw-ml-fixtures")
      .config("spark.ext.h2o.extra.properties", "-ip 127.0.0.1")
      .config("spark.ext.h2o.log.dir", "ml/build/h2ologs-fixtures")
      .getOrCreate()
    try generate(spark)
    finally {
      // Stopping an H2OContext also stops Spark and exits the JVM, so it comes last.
      H2OContext.get() match {
        case Some(hc) => hc.stop(stopSparkContext = true)
        case None => spark.stop()
      }
    }
  }

  private def generate(spark: SparkSession): Unit = {
    val scala = Properties.versionNumberString
    require(
      scala.startsWith("2.12.") && spark.version.startsWith("3.5."),
      s"$Root holds Scala 2.12 / Spark 3.5 fixtures; this build is Scala $scala / Spark ${spark.version}.")

    FileUtils.deleteDirectory(new File(Root))

    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(InputCsv)
      .withColumn("CAPSULE", col("CAPSULE").cast(StringType))
      .coalesce(1)
      .write
      .parquet(InputPath)

    EstimatorFixtures.foreach(fixture => fixture.pipeline(spark).write.save(fixture.pipelinePath))

    H2OContext.getOrCreate(new H2OConf().setClusterSize(1))
    val input = spark.read.parquet(InputPath)
    TrainedFixtures.foreach { fixture =>
      val model = fixture.pipeline(spark).fit(input)
      model.write.save(fixture.pipelinePath)
      val output = model.transform(input)
      output.coalesce(1).write.parquet(fixture.expectedPath)
      FileUtils.writeStringToFile(new File(fixture.schemaPath), output.schema.prettyJson + "\n", StandardCharsets.UTF_8)
    }
  }
}
