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

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import ai.h2o.sparkling.ScoringTestUtils.assertSameRowsUpToRounding
import ai.h2o.sparkling.SparkOnlyTestContext
import ai.h2o.sparkling.ml.models.ScoringFixtures._
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.DataType
import org.scalatest.funsuite.AnyFunSuite

/**
  * Loads the frozen [[ScoringFixtures]] with the current build: each saved stage must reproduce the predictions stored
  * when it was generated, and must survive a save and load through the current writer.
  */
abstract class CrossVersionLoadTestBase(fixtures: Seq[Fixture]) extends AnyFunSuite with SparkOnlyTestContext {

  private def input(fixture: Fixture): DataFrame = spark.read.parquet(fixture.dataset.path)

  private def assertStoredOutput(fixture: Fixture, produced: DataFrame): Unit = {
    val schemaJson = new String(Files.readAllBytes(Paths.get(fixture.schemaPath)), StandardCharsets.UTF_8)
    assert(produced.schema == DataType.fromJson(schemaJson), s"Output schema changed: ${produced.schema.prettyJson}")
    // The predictions were stored on one CPU architecture and are reproduced on any: see assertSameRowsUpToRounding.
    assertSameRowsUpToRounding(spark.read.parquet(fixture.expectedPath), produced)
  }

  fixtures.foreach { fixture =>
    test(s"${fixture.name}: the saved stage loads and reproduces the stored predictions") {
      val stage = load(fixture, fixture.modelPath)
      assertStoredOutput(fixture, stage.transform(input(fixture)))
    }

    test(s"${fixture.name}: the loaded stage round-trips through the current writer") {
      val path = s"scoring/build/cross-version/${fixture.name}"
      save(load(fixture, fixture.modelPath), path)
      assertStoredOutput(fixture, load(fixture, path).transform(input(fixture)))
    }
  }
}
