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

import ai.h2o.sparkling.ScoringTestUtils.assertDataFramesAreIdentical
import ai.h2o.sparkling.ml.models.ScoringFixtures._
import ai.h2o.sparkling.utils.DataFrameSerializationWrappers.{DataFrameArraySerializationWrapper, DataFrameSerializationWrapper}
import org.apache.spark.ml.param.Params
import org.apache.spark.sql.DataFrame
import org.junit.runner.RunWith
import org.scalatest.junit.JUnitRunner

/**
  * H2O-3 MOJO fixtures. Besides predictions, every parameter of the saved model (details, metrics and metric objects,
  * scoring history, algorithm-specific tables) and of its cross-validation models must equal what the current build
  * reads from the embedded MOJO, and must survive a save and load through the current writer.
  */
@RunWith(classOf[JUnitRunner])
class CrossVersionMOJOLoadTestSuite extends CrossVersionLoadTestBase(ScoringFixtures.MOJOModels) {

  private def loadModel(fixture: Fixture, path: String): H2OMOJOModel = mojoModelOf(fixture, load(fixture, path)).get

  // The number of cross-validation models is checked against the catalog: a model read from a MOJO has none.
  private val numberOfCVModels = "numberOfCrossValidationModels"

  ScoringFixtures.MOJOModels.foreach { fixture =>
    test(s"${fixture.name}: the saved model details equal those read from its MOJO") {
      val loaded = loadModel(fixture, fixture.modelPath)
      assertSameParams(fromEmbeddedMojo(loaded, fixture), loaded, ignored = Set(numberOfCVModels))

      val children = Option(loaded.getCrossValidationModels()).getOrElse(Seq.empty)
      assert(children.map(_.uid) == fixture.crossValidationMojos.map(new File(_).getName))
      assert(loaded.getOrDefault(loaded.numberOfCrossValidationModels) == fixture.crossValidationMojos.length)
      children.foreach(child => assertSameParams(fromEmbeddedMojo(child, fixture), child))
    }

    test(s"${fixture.name}: the model details round-trip through the current writer") {
      val loaded = loadModel(fixture, fixture.modelPath)
      val path = s"scoring/build/cross-version-details/${fixture.name}"
      save(load(fixture, fixture.modelPath), path)
      assertSameModel(loaded, loadModel(fixture, path))
    }
  }

  private def fromEmbeddedMojo(model: H2OMOJOModel, fixture: Fixture): H2OMOJOModel =
    H2OMOJOModel.createFromMojo(model.getMojo(), model.uid, fixture.settings)

  private def assertSameModel(expected: H2OMOJOModel, actual: H2OMOJOModel): Unit = {
    assertSameParams(expected, actual)
    val expectedChildren = Option(expected.getCrossValidationModels()).getOrElse(Seq.empty)
    val actualChildren = Option(actual.getCrossValidationModels()).getOrElse(Seq.empty)
    assert(actualChildren.map(_.uid) == expectedChildren.map(_.uid))
    expectedChildren.zip(actualChildren).foreach { case (e, a) => assertSameModel(e, a) }
  }

  private def assertSameParams(expected: Params, actual: Params, ignored: Set[String] = Set.empty): Unit = {
    assert(actual.getClass == expected.getClass)
    expected.params.filterNot(param => ignored.contains(param.name)).foreach { param =>
      def value(params: Params) =
        params.get(params.getParam(param.name)).orElse(params.getDefault(params.getParam(param.name)))
      assertSameValue(s"${expected.getClass.getSimpleName}.${param.name}", value(expected), value(actual))
    }
  }

  private def assertSameValue(name: String, expected: Any, actual: Any): Unit = (expected, actual) match {
    case (Some(e), Some(a)) => assertSameValue(name, e, a)
    case (null, null) | (None, None) =>
    case (e: DataFrameSerializationWrapper, a: DataFrameSerializationWrapper) =>
      assertSameValue(name, e.getDataFrame(), a.getDataFrame())
    case (e: DataFrameArraySerializationWrapper, a: DataFrameArraySerializationWrapper) =>
      assertSameValue(name, e.getDataFrames(), a.getDataFrames())
    case (e: DataFrame, a: DataFrame) => assertDataFramesAreIdentical(e, a)
    case (e: Params, a: Params) => assertSameParams(e, a)
    case (e: Array[_], a: Array[_]) =>
      assert(e.length == a.length, s"$name: ${e.length} vs ${a.length} elements")
      e.zip(a).zipWithIndex.foreach { case ((x, y), i) => assertSameValue(s"$name[$i]", x, y) }
    case (e: Map[_, _], a: Map[_, _]) =>
      assert(e.keySet == a.keySet, s"$name: keys ${e.keySet} vs ${a.keySet}")
      e.keys.foreach(key => assertSameValue(s"$name[$key]", e(key), a.asInstanceOf[Map[Any, Any]](key)))
    case (e: Double, a: Double) => assert(e == a || (e.isNaN && a.isNaN), s"$name: $e vs $a")
    case (e: Float, a: Float) => assert(e == a || (e.isNaN && a.isNaN), s"$name: $e vs $a")
    case (e, a) => assert(e == a, s"$name: $e vs $a")
  }
}
