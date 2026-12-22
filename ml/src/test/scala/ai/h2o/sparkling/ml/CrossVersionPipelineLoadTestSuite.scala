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
import java.lang.reflect.Modifier
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.jar.JarFile

import ai.h2o.sparkling.ScoringTestUtils.{assertSameModel, assertSameParams, assertSameRowsUpToRounding}
import ai.h2o.sparkling.SparkTestContext
import ai.h2o.sparkling.ml.MLFixtures._
import ai.h2o.sparkling.ml.algos.H2OGBM
import ai.h2o.sparkling.ml.models.H2OMOJOModel
import ai.h2o.sparkling.ml.params.{NonSerializableNullableDataFrameParam, NullableStringParam}
import org.apache.spark.ml.param._
import org.apache.spark.ml.{Estimator, Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.types.DataType
import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.junit.JUnitRunner

import scala.collection.JavaConverters._

/**
  * Loads the frozen [[MLFixtures]] with the current build, without starting H2O:
  *  - a saved `Pipeline` of estimators must hold every param exactly as the catalog configures it;
  *  - a saved `PipelineModel` must reproduce the stored predictions, and its stages (with cross-validation models)
  *    must survive a save and load through the current writer.
  */
@RunWith(classOf[JUnitRunner])
class CrossVersionPipelineLoadTestSuite extends AnyFunSuite with SparkTestContext {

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
    // The predictions were stored on one CPU architecture and are reproduced on any: see assertSameRowsUpToRounding.
    assertSameRowsUpToRounding(spark.read.parquet(fixture.expectedPath), produced)
  }

  /** Param classes that need no fixture: their values JSON-encode as one scalar, or are never saved. */
  private val ScalarParamClasses: Set[Class[_]] = Set(
    classOf[Param[_]],
    classOf[BooleanParam],
    classOf[IntParam],
    classOf[LongParam],
    classOf[FloatParam],
    classOf[DoubleParam],
    classOf[NullableStringParam],
    // Always written as null, by design: a validation data frame is not saved with the estimator.
    classOf[NonSerializableNullableDataFrameParam])

  /** Every concrete Sparkling Water estimator, found on the classpath so that a new one cannot be missed. */
  private def sparklingWaterEstimators: Seq[Params] = {
    val anchor = classOf[H2OGBM]
    val root = Paths.get(anchor.getProtectionDomain.getCodeSource.getLocation.toURI)
    val classFiles =
      if (Files.isDirectory(root)) {
        val walk = Files.walk(root)
        try walk.iterator().asScala.map(root.relativize(_).toString.replace(File.separatorChar, '/')).toList
        finally walk.close()
      } else {
        val jar = new JarFile(root.toFile)
        try jar.entries().asScala.map(_.getName).toList
        finally jar.close()
      }
    classFiles
      .filter(name => name.startsWith("ai/h2o/sparkling/ml/") && name.endsWith(".class") && !name.contains("$"))
      .map(name => Class.forName(name.stripSuffix(".class").replace('/', '.')))
      .filter { c =>
        classOf[Estimator[_]].isAssignableFrom(c) && !Modifier.isAbstract(c.getModifiers) &&
        Modifier.isPublic(c.getModifiers) && c.getConstructors.exists(
          _.getParameterTypes.sameElements(Array(classOf[String])))
      }
      .map(_.getConstructor(classOf[String]).newInstance("estimator").asInstanceOf[Params])
  }

  /** H2O keeps `nfolds` cross-validation models when `keepCrossValidationModels` is set, none otherwise. */
  private def keptCrossValidationModels(estimator: PipelineStage): Int = {
    def value[T](name: String): Option[T] =
      if (estimator.hasParam(name)) Some(estimator.getOrDefault(estimator.getParam(name)).asInstanceOf[T]) else None
    if (value[Boolean]("keepCrossValidationModels").contains(true)) value[Int]("nfolds").getOrElse(0) else 0
  }

  private def roundTripPath(fixture: Fixture): String =
    s"ml/build/cross-version/${fixture.kind.directory}/${fixture.name}"

  test("estimator fixtures set a value for every collection-typed param class an estimator declares") {
    val declared =
      sparklingWaterEstimators.flatMap(e => e.params.map(p => p.getClass -> s"${e.getClass.getSimpleName}.${p.name}"))
    val covered = EstimatorFixtures
      .flatMap(_.pipeline(spark).getStages)
      .flatMap(stage => stage.params.filter(p => stage.isSet(p) && stage.getOrDefault(p) != null))
      .map(_.getClass)
      .toSet
    val missing = declared
      .filterNot { case (paramClass, _) => ScalarParamClasses(paramClass) || covered(paramClass) }
      .groupBy(_._1)
      .map { case (paramClass, examples) => s"${paramClass.getSimpleName} (e.g. ${examples.head._2})" }
    assert(declared.size > 100, "the classpath scan found too few estimator params")
    if (missing.nonEmpty) fail(s"No estimator fixture sets: ${missing.toSeq.sorted.mkString(", ")}")
  }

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
