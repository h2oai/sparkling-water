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

import java.io.{File, FileOutputStream}
import java.nio.charset.StandardCharsets
import java.util.zip.{ZipEntry, ZipFile, ZipOutputStream}

import ai.h2o.sparkling.MOJOGetterTestUtils.assertAllGettersReturn
import ai.h2o.sparkling.SparkTestContext
import ai.h2o.sparkling.ml.MLFixtures._
import ai.h2o.sparkling.ml.models.{H2OGLMMOJOModel, H2OMOJOModel, H2OMOJOSettings, H2OTargetEncoderMOJOModel}
import ai.h2o.sparkling.utils.ScalaUtils.withResource
import org.apache.commons.io.IOUtils
import org.apache.spark.ml.PipelineModel
import org.apache.spark.sql.SparkSession
import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.junit.JUnitRunner
import _root_.water.genmodel.AbstractBuildVersion

import scala.collection.JavaConverters._

/**
  * Every getter of the H2O stages in the frozen trained [[MLFixtures]] (pipelines fitted by Sparkling Water on H2O-3
  * 3.46.0.6) returns, without starting H2O: both of the loaded stage and of a model created afresh from the MOJO it
  * holds, under `spark.testing`.
  */
@RunWith(classOf[JUnitRunner])
class CrossVersionPipelineGettersTestSuite extends AnyFunSuite with SparkTestContext {

  override def createSparkSession(): SparkSession = sparkSession("local[*]")

  TrainedFixtures.foreach { fixture =>
    test(s"${fixture.name}: every getter of the loaded H2O stages returns") {
      val stages = PipelineModel.load(fixture.pipelinePath).stages.collect {
        case model: H2OMOJOModel => model
        case model: H2OTargetEncoderMOJOModel => model
      }
      assert(stages.nonEmpty)
      stages.foreach(stage => assertAllGettersReturn(stage, s"${fixture.name}/${stage.uid}"))
    }

    test(s"${fixture.name}: every getter of a model created from the MOJO of each stage returns") {
      val models = PipelineModel.load(fixture.pipelinePath).stages.collect { case model: H2OMOJOModel => model }
      models.foreach { model =>
        val created = H2OMOJOModel.createFromMojo(model.getMojo(), model.uid, H2OMOJOSettings.default)
        assertAllGettersReturn(created, s"${fixture.name}/${model.uid}")
      }
    }
  }

  private def glmBinomial(): H2OGLMMOJOModel =
    PipelineModel
      .load(TrainedFixtures.find(_.name == "glm_binomial").get.pipelinePath)
      .stages
      .head
      .asInstanceOf[H2OGLMMOJOModel]

  test("glm_binomial: what H2O-3 3.46.0.6 did not write reads as the default, the rest as saved") {
    val model = glmBinomial()
    // Added in H2O-3 3.46.0.11 (two parameters and an output).
    assert(model.getControlVariables() == null)
    assert(!model.getRemoveOffsetEffects())
    assert(model.getScoringHistoryUnrestrictedModel() == null)
    // Added in H2O-3 3.48.0.1: a metrics output (a map and an object, as the training metrics) and its summary.
    assert(model.getCrossValidationMetricsUnrestrictedModel() == Map.empty)
    assert(model.getCrossValidationMetricsUnrestrictedModelObject() == null)
    assert(model.getCrossValidationMetricsSummaryUnrestrictedModel() == null)
    // Saved values are not replaced by defaults.
    assert(model.getFamily() == "binomial")
    assert(model.getSeed() == 42L)
    assert(model.getCoefficients() != null)
  }

  test("A missing output fails under spark.testing in a MOJO written by the H2O-3 version of this build") {
    val buildVersion = AbstractBuildVersion.getBuildVersion().projectVersion()
    val mojo = withH2OVersion(glmBinomial().getMojo(), buildVersion)
    val thrown = intercept[AssertionError](H2OMOJOModel.createFromMojo(mojo, "glm_current", H2OMOJOSettings.default))
    assert(thrown.getMessage.contains("'scoring_history_unrestricted_model'"))
  }

  /** A copy of the MOJO whose `model.ini` names `version` as the H2O-3 version that wrote it. */
  private def withH2OVersion(mojo: File, version: String): File = {
    val copy = File.createTempFile("glm_binomial_", ".mojo")
    copy.deleteOnExit()
    withResource(new ZipFile(mojo)) { source =>
      withResource(new ZipOutputStream(new FileOutputStream(copy))) { target =>
        source.entries().asScala.foreach { entry =>
          val bytes = withResource(source.getInputStream(entry))(IOUtils.toByteArray)
          val content = if (entry.getName == "model.ini") {
            new String(bytes, StandardCharsets.UTF_8)
              .replaceAll("(?m)^h2o_version = .*$", s"h2o_version = $version")
              .getBytes(StandardCharsets.UTF_8)
          } else {
            bytes
          }
          target.putNextEntry(new ZipEntry(entry.getName))
          target.write(content)
          target.closeEntry()
        }
      }
    }
    copy
  }
}
