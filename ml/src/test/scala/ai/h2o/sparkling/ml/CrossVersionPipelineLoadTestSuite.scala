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

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

import ai.h2o.sparkling.ScoringTestUtils.{assertSameModel, assertSameParams, assertSameRows}
import ai.h2o.sparkling.SparkTestContext
import ai.h2o.sparkling.ml.MLFixtures._
import ai.h2o.sparkling.ml.models.H2OMOJOModel
import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types.DataType
import org.junit.runner.RunWith
import org.scalatest.FunSuite
import org.scalatest.junit.JUnitRunner

/**
  * Loads the frozen [[MLFixtures]] with the current build, without starting H2O:
  *  - a saved `Pipeline` of estimators must hold every param exactly as the catalog configures it;
  *  - a saved `PipelineModel` must reproduce the stored predictions, and its stages (with cross-validation models)
  *    must survive a save and load through the current writer.
  */
@RunWith(classOf[JUnitRunner])
class CrossVersionPipelineLoadTestSuite extends FunSuite with SparkTestContext {

  override def createSparkSession(): SparkSession = sparkSession("local[*]")

  private def input: DataFrame = spark.read.parquet(InputPath)

  private def assertSameStages(expected: Pipeline, actual: Pipeline): Unit = {
    assert(actual.getStages.length == expected.getStages.length)
    expected.getStages.zip(actual.getStages).foreach { case (e, a) => assertSameParams(e, a) }
  }

  private def assertSameStages(expected: PipelineModel, actual: PipelineModel): Unit = {
    assert(actual.stages.map(_.uid).toSeq == expected.stages.map(_.uid).toSeq)
    expected.stages.zip(actual.stages).foreach {
      case (e: H2OMOJOModel, a: H2OMOJOModel) => assertSameModel(e, a)
      case (e, a) => assertSameParams(e, a)
    }
  }

  private def assertStoredOutput(fixture: Fixture, produced: DataFrame): Unit = {
    val schemaJson = new String(Files.readAllBytes(Paths.get(fixture.schemaPath)), StandardCharsets.UTF_8)
    assert(produced.schema == DataType.fromJson(schemaJson), s"Output schema changed: ${produced.schema.prettyJson}")
    assertSameRows(spark.read.parquet(fixture.expectedPath), produced)
  }

  /** H2O keeps `nfolds` cross-validation models when `keepCrossValidationModels` is set, none otherwise. */
  private def keptCrossValidationModels(estimator: PipelineStage): Int = {
    def value[T](name: String): Option[T] =
      if (estimator.hasParam(name)) Some(estimator.getOrDefault(estimator.getParam(name)).asInstanceOf[T]) else None
    if (value[Boolean]("keepCrossValidationModels").contains(true)) value[Int]("nfolds").getOrElse(0) else 0
  }

  private def roundTripPath(fixture: Fixture): String =
    s"ml/build/cross-version/${fixture.kind.directory}/${fixture.name}"

  EstimatorFixtures.foreach { fixture =>
    test(s"estimators/${fixture.name}: the saved pipeline holds every param as configured") {
      assertSameStages(fixture.pipeline(spark), Pipeline.load(fixture.pipelinePath))
    }

    test(s"estimators/${fixture.name}: the loaded pipeline round-trips through the current writer") {
      val loaded = Pipeline.load(fixture.pipelinePath)
      loaded.write.overwrite().save(roundTripPath(fixture))
      assertSameStages(loaded, Pipeline.load(roundTripPath(fixture)))
    }
  }

  TrainedFixtures.foreach { fixture =>
    test(s"trained/${fixture.name}: the saved model loads and reproduces the stored predictions") {
      assertStoredOutput(fixture, PipelineModel.load(fixture.pipelinePath).transform(input))
    }

    // The round trip below compares the loaded model with itself reloaded: this anchors it to what was trained.
    test(s"trained/${fixture.name}: the saved model holds the cross-validation models it was trained with") {
      val estimators = fixture.pipeline(spark).getStages
      val models = PipelineModel.load(fixture.pipelinePath).stages
      assert(models.length == estimators.length)
      estimators.zip(models).foreach {
        case (estimator, model: H2OMOJOModel) =>
          val loaded = Option(model.getCrossValidationModels()).map(_.size).getOrElse(0)
          assert(loaded == keptCrossValidationModels(estimator), s"cross-validation models of ${model.uid}")
        case _ =>
      }
    }

    test(s"trained/${fixture.name}: the loaded model round-trips through the current writer") {
      val loaded = PipelineModel.load(fixture.pipelinePath)
      loaded.write.overwrite().save(roundTripPath(fixture))
      val reloaded = PipelineModel.load(roundTripPath(fixture))
      assertSameStages(loaded, reloaded)
      assertStoredOutput(fixture, reloaded.transform(input))
    }
  }
}
