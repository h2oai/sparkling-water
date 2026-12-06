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

import ai.h2o.sparkling.ScoringTestUtils.assertDataFramesAreIdentical
import ai.h2o.sparkling.ml.models.ScoringFixtures._
import org.apache.spark.sql.DataFrame
import org.junit.runner.RunWith
import org.scalatest.junit.JUnitRunner

/**
  * H2O-3 MOJO fixtures. Besides predictions, the model details serialised into the saved metadata (metrics, scoring
  * history, feature importances, cross-validation models) must equal those the current build reads from the MOJO
  * embedded in the fixture.
  */
@RunWith(classOf[JUnitRunner])
class CrossVersionMOJOLoadTestSuite extends CrossVersionLoadTestBase(ScoringFixtures.MOJOModels) {

  ScoringFixtures.MOJOModels.filter(_.format == MOJOModel).foreach { fixture =>
    test(s"${fixture.name}: the saved model details equal those read from its MOJO") {
      val loaded = H2OMOJOModel.load(fixture.modelPath)
      val fresh = H2OMOJOModel.createFromMojo(loaded.getMojo(), loaded.uid, fixture.settings)
      assertSameDetails(fresh, loaded)
    }
  }

  private def assertSameDetails(expected: H2OMOJOModel, loaded: H2OMOJOModel): Unit = {
    assert(loaded.getClass == expected.getClass)
    assert(loaded.getModelCategory() == expected.getModelCategory())
    assert(loaded.getModelDetails() == expected.getModelDetails())
    assert(loaded.getTrainingParams() == expected.getTrainingParams())
    assertSameMetrics(expected.getTrainingMetrics(), loaded.getTrainingMetrics())
    assertSameMetrics(expected.getValidationMetrics(), loaded.getValidationMetrics())
    assertSameMetrics(expected.getCrossValidationMetrics(), loaded.getCrossValidationMetrics())
    assertSameFrame(expected.getModelSummary(), loaded.getModelSummary())
    assertSameFrame(expected.getScoringHistory(), loaded.getScoringHistory())
    assertSameFrame(expected.getFeatureImportances(), loaded.getFeatureImportances())
    assertSameFrame(expected.getCrossValidationMetricsSummary(), loaded.getCrossValidationMetricsSummary())
    assertSameFrame(expected.getCoefficients(), loaded.getCoefficients())

    val expectedCV = Option(expected.getCrossValidationModels()).getOrElse(Seq.empty)
    val loadedCV = Option(loaded.getCrossValidationModels()).getOrElse(Seq.empty)
    assert(loadedCV.length == expectedCV.length)
    expectedCV.zip(loadedCV).foreach { case (e, l) => assertSameDetails(e, l) }
  }

  // Compared as text: NaN metrics are common and NaN != NaN.
  private def assertSameMetrics(expected: Map[String, Double], loaded: Map[String, Double]): Unit = {
    def text(metrics: Map[String, Double]) = Option(metrics).map(_.toSeq.sortBy(_._1).toString)
    assert(text(loaded) == text(expected))
  }

  private def assertSameFrame(expected: DataFrame, loaded: DataFrame): Unit = (Option(expected), Option(loaded)) match {
    case (Some(e), Some(l)) => assertDataFramesAreIdentical(e, l)
    case (e, l) => assert(e.isEmpty && l.isEmpty, s"Only one of the frames is null: expected $e, loaded $l")
  }
}
