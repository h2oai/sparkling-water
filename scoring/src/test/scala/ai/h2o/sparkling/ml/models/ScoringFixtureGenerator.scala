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

package ai.h2o.sparkling.ml.models

import java.io.File
import java.nio.charset.StandardCharsets

import ai.h2o.sparkling.ml.models.ScoringFixtures._
import org.apache.commons.io.FileUtils
import org.apache.spark.sql.SparkSession

import scala.util.Properties

/**
  * Writes [[ScoringFixtures]] from scratch: `./gradlew :sparkling-water-scoring:generateScoringFixtures`.
  *
  * The fixtures are frozen once committed; regenerate only to add fixtures, and only with the build the fixture set is
  * named after. Each run deletes [[ScoringFixtures.Root]] first, so a rerun or a rerun after a crash ends in the same
  * layout (uids and timestamps in the metadata differ between runs). Expected predictions come from the stage in
  * memory, never from a reloaded copy, so the load suites catch anything that saving loses.
  */
object ScoringFixtureGenerator {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName(getClass.getSimpleName)
      .config("spark.driver.memory", "1G")
      .getOrCreate()
    try generate(spark)
    finally spark.stop()
  }

  private def generate(spark: SparkSession): Unit = {
    val scala = Properties.versionNumberString
    require(
      scala.startsWith("2.12.") && spark.version.startsWith("3.5."),
      s"$Root holds Scala 2.12 / Spark 3.5 fixtures; this build is Scala $scala / Spark ${spark.version}.")

    FileUtils.deleteDirectory(new File(Root))

    Datasets.foreach { dataset =>
      spark.read
        .option("header", "true")
        .option("inferSchema", dataset.inferSchema.toString)
        .csv(dataset.csv)
        .coalesce(1)
        .write
        .parquet(dataset.path)
    }

    All.foreach { fixture =>
      val input = spark.read.parquet(fixture.dataset.path)
      val stage = create(fixture, input)
      save(stage, fixture.modelPath)
      val output = stage.transform(input)
      output.coalesce(1).write.parquet(fixture.expectedPath)
      FileUtils.writeStringToFile(new File(fixture.schemaPath), output.schema.prettyJson + "\n", StandardCharsets.UTF_8)
    }
  }
}
