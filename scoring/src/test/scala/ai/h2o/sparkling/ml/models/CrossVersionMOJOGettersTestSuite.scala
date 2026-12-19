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
import java.util.zip.ZipFile

import ai.h2o.sparkling.MOJOGetterTestUtils.{assertAllGettersReturn, failingGetters}
import ai.h2o.sparkling.SparkOnlyTestContext
import ai.h2o.sparkling.ml.models.ScoringFixtures._
import ai.h2o.sparkling.utils.ScalaUtils.withResource
import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.junit.JUnitRunner

/**
  * Every getter of the frozen [[ScoringFixtures]] H2O-3 MOJO models returns: both of the model saved by Sparkling Water
  * for H2O-3 3.46 and of one created afresh from its source MOJO (written by an older H2O-3) under `spark.testing`;
  * and of a model created from every other H2O-3 MOJO the tests use (more algorithms, older H2O-3 versions).
  */
@RunWith(classOf[JUnitRunner])
class CrossVersionMOJOGettersTestSuite extends AnyFunSuite with SparkOnlyTestContext {

  ScoringFixtures.MOJOModels.foreach { fixture =>
    test(s"${fixture.name}: every getter of the saved model returns") {
      val model = mojoModelOf(fixture, load(fixture, fixture.modelPath)).get
      assertAllGettersReturn(model, fixture.name)
    }

    test(s"${fixture.name}: every getter of a model created from its source MOJO returns") {
      val model = H2OMOJOModel.createFromMojo(new File(fixture.mojo), fixture.name, fixture.settings)
      assertAllGettersReturn(model, fixture.name)
    }
  }

  /** The H2O-3 MOJOs the tests use, written by H2O-3 3.10 to 3.36; a Driverless AI pipeline has no `model.ini`. */
  private val olderH2OMojos: Seq[File] = new File("ml/src/test/resources")
    .listFiles()
    .filter(_.getName.endsWith(".mojo"))
    .filter(file => withResource(new ZipFile(file))(_.getEntry("model.ini") != null))
    .sortBy(_.getName)
    .toSeq

  test("every getter of a model created from each H2O-3 MOJO in ml/src/test/resources returns") {
    assert(olderH2OMojos.nonEmpty)
    val failures = olderH2OMojos.flatMap { mojo =>
      failingGetters(H2OMOJOModel.createFromMojo(mojo, mojo.getName, H2OMOJOSettings.default), mojo.getName)
    }
    assert(failures.isEmpty, s"${failures.size} getters threw:\n${failures.mkString("\n")}")
  }
}
