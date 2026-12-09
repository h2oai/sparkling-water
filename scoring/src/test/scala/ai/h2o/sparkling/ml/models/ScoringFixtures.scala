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

import java.io.{File, FileInputStream}

import ai.h2o.sparkling.utils.ScalaUtils.withResource
import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage, Transformer}
import org.apache.spark.ml.util.MLWritable
import org.apache.spark.sql.DataFrame

/**
  * Persistence fixtures saved by Sparkling Water built for Spark 3.5, Scala 2.12 and H2O-3 3.46. They are written once
  * by [[ScoringFixtureGenerator]] and then frozen: later builds (Scala 2.13, Spark 4.x, JDK 21) must load them and
  * reproduce the stored predictions ([[CrossVersionMOJOLoadTestSuite]], [[CrossVersionMOJOPipelineLoadTestSuite]]).
  *
  * Layout under [[ScoringFixtures.Root]] (paths relative to the repository root, the test working directory):
  *  - `input/<dataset>/`: the scored rows as Parquet, so later Spark versions never re-infer a CSV schema;
  *  - `<fixture>/model/`: the saved stage;
  *  - `<fixture>/expected/`: the stage's transform output at generation time, as Parquet;
  *  - `<fixture>/schema.json`: the exact schema of that output (Parquet drops nested nullability).
  */
private[models] object ScoringFixtures {

  val Root = "scoring/src/test/resources/sw_scoring_scala_2.12_3.46"

  /** A CSV in examples/smalldata, read once by the generator and stored as Parquet under `input/`. */
  sealed abstract class Dataset(val name: String, val csv: String, val inferSchema: Boolean) {
    def path: String = s"$Root/input/$name"
  }
  case object Prostate extends Dataset("prostate", "examples/smalldata/prostate/prostate.csv", inferSchema = true)
  case object Iris extends Dataset("iris", "examples/smalldata/iris/iris_wheader.csv", inferSchema = true)

  /** Prostate with string columns: the Driverless AI pipeline parses its inputs itself. */
  case object ProstateStrings
    extends Dataset("prostate_strings", "examples/smalldata/prostate/prostate.csv", inferSchema = false)

  /** The `example.csv` shipped with a Driverless AI pipeline in `ml/src/test/resources/<dir>/`, as strings. */
  sealed abstract class DriverlessAiExample(name: String, dir: String)
    extends Dataset(name, s"ml/src/test/resources/$dir/example.csv", inferSchema = false)
  case object ShapleyExample extends DriverlessAiExample("dai_shapley_example", "daiMojoShapley")
  case object ShapleyInternalExample
    extends DriverlessAiExample("dai_shapley_internal_example", "daiMojoShapleyInternal")
  case object PredictionIntervalExample
    extends DriverlessAiExample("dai_prediction_interval_example", "daiPredictionInterval")
  case object MultipleOutputsExample
    extends DriverlessAiExample("dai_multiple_outputs_example", "mojo2_multiple_outputs")

  /** How a fixture stage is saved and how it must be loaded. */
  sealed trait Format

  /** `H2OMOJOModel.write` and `H2OMOJOModel.load`. */
  case object MOJOModel extends Format

  /** A Spark `PipelineModel` holding one `H2OMOJOModel`: the persistence path of Spark ML users. */
  case object SparkPipelineOfMOJOModel extends Format

  /** `H2OMOJOPipelineModel` (Driverless AI MOJO): creating and scoring it needs a Driverless AI licence. */
  case object MOJOPipeline extends Format

  /**
    * @param mojo path of the source MOJO, relative to the repository root; only the generator reads it.
    * @param crossValidationMojos MOJOs attached as cross-validation models. A MOJO file carries cross-validation
    *                             metrics but not the models, which only an H2O training run produces; the generator
    *                             attaches these so that their persistence is covered. Their file names are their uids.
    */
  final case class Fixture(
      name: String,
      mojo: String,
      dataset: Dataset,
      format: Format,
      settings: H2OMOJOSettings = H2OMOJOSettings.default,
      crossValidationMojos: Seq[String] = Seq.empty) {
    def modelPath: String = s"$Root/$name/model"
    def expectedPath: String = s"$Root/$name/expected"
    def schemaPath: String = s"$Root/$name/schema.json"
  }

  private val Mojos = "ml/src/test/resources"

  val MOJOModels: Seq[Fixture] = Seq(
    Fixture("gbm_binomial", s"$Mojos/binom_model_prostate.mojo", Prostate, MOJOModel),
    Fixture(
      "gbm_binomial_contributions",
      s"$Mojos/binom_model_prostate.mojo",
      Prostate,
      MOJOModel,
      H2OMOJOSettings(withContributions = true, withLeafNodeAssignments = true, withStageResults = true)),
    Fixture(
      "gbm_cross_validation",
      s"$Mojos/gbm_cv.mojo",
      Prostate,
      MOJOModel,
      crossValidationMojos = Seq(
        s"$Mojos/binom_model_prostate.mojo",
        s"$Mojos/regre_model_prostate.mojo",
        s"$Mojos/deep_learning_prostate.mojo")),
    Fixture("regression", s"$Mojos/regre_model_prostate.mojo", Prostate, MOJOModel),
    Fixture("multinomial", s"$Mojos/multi_model_iris.mojo", Iris, MOJOModel),
    Fixture("deep_learning", s"$Mojos/deep_learning_prostate.mojo", Prostate, MOJOModel),
    Fixture("stacked_ensemble", s"$Mojos/stacked_ensemble_prostate.mojo", Prostate, MOJOModel),
    Fixture("pca", s"$Mojos/pca_prostate.mojo", Prostate, MOJOModel),
    Fixture("spark_pipeline_gbm_binomial", s"$Mojos/binom_model_prostate.mojo", Prostate, SparkPipelineOfMOJOModel))

  /** Each settings flag that adds output columns (`outputSubCols*`/`outputSubTypes*`) is held by one fixture. */
  val MOJOPipelines: Seq[Fixture] = Seq(
    Fixture("dai_pipeline", s"$Mojos/mojo2data/pipeline.mojo", ProstateStrings, MOJOPipeline),
    Fixture(
      "dai_pipeline_contributions",
      s"$Mojos/daiMojoShapley/pipeline.mojo",
      ShapleyExample,
      MOJOPipeline,
      H2OMOJOSettings(withContributions = true)),
    Fixture(
      "dai_pipeline_internal_contributions",
      s"$Mojos/daiMojoShapleyInternal/pipeline.mojo",
      ShapleyInternalExample,
      MOJOPipeline,
      H2OMOJOSettings(withInternalContributions = true)),
    Fixture(
      "dai_pipeline_prediction_interval",
      s"$Mojos/daiPredictionInterval/pipeline.mojo",
      PredictionIntervalExample,
      MOJOPipeline,
      H2OMOJOSettings(withPredictionInterval = true)),
    Fixture(
      "dai_pipeline_multiple_outputs",
      s"$Mojos/mojo2_multiple_outputs/pipeline.mojo",
      MultipleOutputsExample,
      MOJOPipeline))

  val All: Seq[Fixture] = MOJOModels ++ MOJOPipelines

  val Datasets: Seq[Dataset] = All.map(_.dataset).distinct

  /** Creates the stage of a fixture from its source MOJO; `input` only fits the (transformer-only) Spark pipeline. */
  def create(fixture: Fixture, input: DataFrame): Transformer = {
    fixture.format match {
      case MOJOModel => createMOJOModel(fixture)
      case SparkPipelineOfMOJOModel =>
        new Pipeline().setStages(Array[PipelineStage](createMOJOModel(fixture))).fit(input)
      case MOJOPipeline =>
        // The uid keys the scoring backend cache (H2OMOJOPipelineCache), so it must differ between pipelines that
        // live in one JVM: the MOJO file names do not (most are `pipeline.mojo`).
        withResource(new FileInputStream(new File(fixture.mojo))) { stream =>
          H2OMOJOPipelineModel.createFromMojo(stream, fixture.name, fixture.settings)
        }
    }
  }

  private def createMOJOModel(fixture: Fixture): H2OMOJOModel = {
    def fromFile(path: String) = H2OMOJOModel.createFromMojo(new File(path), new File(path).getName, fixture.settings)
    val model = fromFile(fixture.mojo)
    if (fixture.crossValidationMojos.nonEmpty) {
      model.setCrossValidationModels(fixture.crossValidationMojos.map(fromFile).toArray)
    }
    model
  }

  /** The H2O-3 MOJO model inside a stage of the fixture's format, if the format has one. */
  def mojoModelOf(fixture: Fixture, stage: Transformer): Option[H2OMOJOModel] = fixture.format match {
    case MOJOModel => Some(stage.asInstanceOf[H2OMOJOModel])
    case SparkPipelineOfMOJOModel => Some(stage.asInstanceOf[PipelineModel].stages.head.asInstanceOf[H2OMOJOModel])
    case MOJOPipeline => None
  }

  /** Loads a stage saved in the format of the fixture. */
  def load(fixture: Fixture, path: String): Transformer = fixture.format match {
    case MOJOModel => H2OMOJOModel.load(path)
    case SparkPipelineOfMOJOModel => PipelineModel.load(path)
    case MOJOPipeline => H2OMOJOPipelineModel.load(path)
  }

  def save(stage: Transformer, path: String): Unit = stage.asInstanceOf[MLWritable].write.overwrite().save(path)
}
