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

import ai.h2o.sparkling.ml.algos._
import ai.h2o.sparkling.ml.features.{ColumnPruner, H2OGLRM, H2OTargetEncoder}
import org.apache.spark.ml.linalg.{DenseMatrix, DenseVector}
import org.apache.spark.ml.param.{Param, ParamMap}
import org.apache.spark.ml.{Pipeline, PipelineStage}
import org.apache.spark.sql.SparkSession

/**
  * Spark ML persistence fixtures saved by Sparkling Water built for Spark 3.5, Scala 2.12 and H2O-3 3.46. They are
  * written once by [[MLFixtureGenerator]] and then frozen: later builds (Scala 2.13, Spark 4.x, JDK 21) must load them
  * ([[CrossVersionPipelineLoadTestSuite]]). `design/persistence-audit.md` lists the params whose encoding is at risk.
  *
  * Layout under [[MLFixtures.Root]] (paths relative to the repository root, the test working directory):
  *  - `input/prostate/`: the training and scoring rows as Parquet;
  *  - `estimators/<fixture>/pipeline/`: a saved `Pipeline` of configured estimators;
  *  - `trained/<fixture>/pipeline/`: the saved `PipelineModel` the pipeline fitted on the input, with
  *    `trained/<fixture>/expected/`, its transform output at generation time, and `trained/<fixture>/schema.json`, the
  *    exact schema of that output (Parquet drops nested nullability).
  */
private[ml] object MLFixtures {

  val Root = "ml/src/test/resources/sw_ml_scala_2.12_3.46"

  val InputCsv = "examples/smalldata/prostate/prostate.csv"

  val InputPath = s"$Root/input/prostate"

  /** What is saved: the pipeline as configured, or the model it fits on the input (which needs H2O). */
  sealed abstract class Kind(val directory: String)
  case object Estimators extends Kind("estimators")
  case object Trained extends Kind("trained")

  /**
    * @param pipeline builds the pipeline from constants only: the load suite rebuilds it to compare every param of the
    *                 saved stages with the configured value.
    */
  final case class Fixture(name: String, kind: Kind, pipeline: SparkSession => Pipeline) {
    def path: String = s"$Root/${kind.directory}/$name"
    def pipelinePath: String = s"$path/pipeline"
    def expectedPath: String = s"$path/expected"
    def schemaPath: String = s"$path/schema.json"
  }

  private def pipelineOf(stages: PipelineStage*): Pipeline = new Pipeline().setStages(stages.toArray)

  private val Label = "CAPSULE"
  private val Features = Array("AGE", "RACE", "DPROS", "DCAPS", "PSA", "VOL", "GLEASON")

  private def gbm(uid: String = "gbm"): H2OGBM =
    new H2OGBM(uid).setLabelCol(Label).setFeaturesCols(Features).setSeed(42).setNtrees(5)

  private def glm(uid: String = "glm"): H2OGLM =
    new H2OGLM(uid).setLabelCol(Label).setFeaturesCols(Features).setSeed(42)

  /** `setInteractionPairs` is a no-op; a raw `set` (as PySparkling's `_set`) still stores and saves the value. */
  private def withInteractionPairs(glm: H2OGLM): H2OGLM = {
    val param = glm.getParam("interactionPairs").asInstanceOf[Param[Array[(String, String)]]]
    glm.copy(ParamMap(param -> Array(("AGE", "PSA"), ("RACE", "DPROS"))))
  }

  // Every stage has a fixed uid: some defaults derive from it (e.g. H2OGLRM.reconstructedCol), and the load suite
  // compares the saved stages with ones the catalog builds afresh.

  /**
    * Every collection-typed `Param` class (each encoding) holds a non-default value in at least one estimator, so a
    * decoder that loses values fails the load suite.
    */
  val EstimatorFixtures: Seq[Fixture] = Seq(
    Fixture(
      "gbm",
      Estimators,
      spark => {
        import spark.implicits._
        pipelineOf(
          gbm()
            .setMonotoneConstraints(Map("AGE" -> 1.0, "PSA" -> -1.0))
            .setInteractionConstraints(Array(Array("AGE", "PSA"), Array("RACE", "DPROS", "GLEASON")))
            .setCalibrateModel(true)
            .setCalibrationDataFrame(Seq((65.0, 1.4, "1"), (70.0, 8.2, "0")).toDF("AGE", "PSA", Label))
            .setBalanceClasses(true)
            .setClassSamplingFactors(Array(1.0f, 2.5f)))
      }),
    Fixture(
      "xgboost",
      Estimators,
      _ =>
        pipelineOf(
          new H2OXGBoost("xgboost")
            .setLabelCol(Label)
            .setFeaturesCols(Features)
            .setMonotoneConstraints(Map("AGE" -> 1.0))
            .setInteractionConstraints(Array(Array("AGE", "PSA"), Array("VOL")))
            .setGpuId(Array(0, 1)))),
    Fixture(
      "glm",
      Estimators,
      spark => {
        import spark.implicits._
        pipelineOf(
          withInteractionPairs(
            glm()
              .setFamily("binomial")
              .setInteractions(Array("RACE", "DPROS"))
              .setMissingValuesHandling("PlugValues")
              .setPlugValues(Map("AGE" -> 65.0, "PSA" -> 1.5))
              .setBetaConstraints(
                Seq(("AGE", -1.0, 1.0), ("PSA", 0.0, 2.0)).toDF("names", "lower_bounds", "upper_bounds"))
              .setLinearConstraints(Seq(("AGE", 1.0, "LessThanEqual", 0), ("constant", -60.0, "LessThanEqual", 0))
                .toDF("names", "values", "types", "constraint_numbers"))))
      }),
    Fixture(
      "deep_learning",
      Estimators,
      _ =>
        pipelineOf(
          new H2ODeepLearning("deep_learning")
            .setLabelCol(Label)
            .setFeaturesCols(Features)
            .setHidden(Array(3, 3))
            .setHiddenDropoutRatios(Array(0.1, 0.2))
            // Square matrices only: NullableMatrixArrayParam writes numRows as numCols, so others do not load.
            .setInitialWeights(Array(
              new DenseMatrix(3, 3, Array(0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)),
              new DenseMatrix(1, 1, Array(0.5))))
            .setInitialBiases(Array(new DenseVector(Array(0.1, 0.2, 0.3)), new DenseVector(Array(0.4))))
            .setSeed(42))),
    Fixture(
      "kmeans",
      Estimators,
      _ =>
        pipelineOf(
          new H2OKMeans("kmeans")
            .setK(2)
            .setUserPoints(Array(Array(60.0, 1.0), Array(70.0, 9.0)))
            .setClusterSizeConstraints(Array(100, 200))
            .setFeaturesCols(Array("AGE", "PSA")))),
    Fixture(
      "gam",
      Estimators,
      _ =>
        pipelineOf(
          new H2OGAM("gam")
            .setLabelCol(Label)
            .setFeaturesCols(Array("AGE", "RACE", "DPROS"))
            .setGamCols(Array(Array("PSA"), Array("VOL")))
            .setBs(Array(2, 2))
            .setNumKnots(Array(5, 6))
            .setSplinesNonNegative(Array(true, false))
            .setSeed(42))),
    Fixture(
      "glrm",
      Estimators,
      spark => {
        import spark.implicits._
        pipelineOf(
          new H2OGLRM("glrm")
            .setInputCols(Array("AGE", "PSA"))
            .setK(2)
            .setUserY(Seq((1.0, 2.0), (3.0, 4.0)).toDF("AGE", "PSA"))
            .setUserX(Seq((0.5, 0.5), (1.0, 0.0)).toDF("x1", "x2")))
      }),
    Fixture(
      "grid_search_gbm",
      Estimators,
      _ =>
        pipelineOf(
          new H2OGridSearch("grid_search")
            .setAlgo(gbm("grid_gbm"))
            .setHyperParameters(Map(
              "ntrees" -> Array[AnyRef](Int.box(5), Int.box(10)),
              "learnRate" -> Array[AnyRef](Double.box(0.1), Double.box(0.05)),
              "histogramType" -> Array[AnyRef]("UniformAdaptive", "Random")))
            .setSelectBestModelBy("AUC"))),
    Fixture(
      "grid_search_deep_learning",
      Estimators,
      _ =>
        pipelineOf(
          new H2OGridSearch("grid_search")
            .setAlgo(new H2ODeepLearning("grid_deep_learning").setLabelCol(Label).setFeaturesCols(Features))
            .setHyperParameters(Map("hidden" -> Array[AnyRef](Array(5, 5), Array(10)))))),
    Fixture(
      "stacked_ensemble",
      Estimators,
      _ =>
        pipelineOf(new H2OStackedEnsemble("stacked_ensemble")
          .setLabelCol(Label)
          .setBaseAlgorithms(Array(gbm("base_gbm").setNfolds(3), withInteractionPairs(glm("base_glm").setNfolds(3)))))),
    Fixture(
      "automl",
      Estimators,
      _ =>
        pipelineOf(
          new H2OAutoML("automl")
            .setLabelCol(Label)
            .setIncludeAlgos(Array("GBM", "GLM"))
            .setMonotoneConstraints(Map("AGE" -> 1.0))
            .setSortMetric("AUC")
            .setMaxModels(3))),
    Fixture(
      "target_encoder",
      Estimators,
      _ =>
        pipelineOf(
          new H2OTargetEncoder("target_encoder")
            .setInputCols(Array(Array("RACE", "DPROS"), Array("DCAPS")))
            .setOutputCols(Array("RACE_DPROS_te", "DCAPS_te"))
            .setLabelCol(Label)
            .setProblemType("Classification")
            .setHoldoutStrategy("KFold"),
          new ColumnPruner("column_pruner").setColumns(Array("RACE", "DPROS")))))

  /** Pipelines trained by Sparkling Water: real cross-validation models and a target encoder model. */
  val TrainedFixtures: Seq[Fixture] = Seq(
    Fixture(
      "target_encoder_gbm_cross_validation",
      Trained,
      _ =>
        pipelineOf(
          new H2OTargetEncoder("target_encoder")
            .setInputCols(Array("RACE", "DPROS", "DCAPS"))
            .setLabelCol(Label)
            .setProblemType("Classification"),
          gbm()
            .setFeaturesCols(Array("AGE", "PSA", "VOL", "GLEASON", "RACE_te", "DPROS_te", "DCAPS_te"))
            .setNfolds(3)
            .setKeepCrossValidationModels(true),
          new ColumnPruner("column_pruner").setColumns(Array("RACE_te", "DPROS_te", "DCAPS_te")))),
    Fixture("glm_binomial", Trained, _ => pipelineOf(glm().setFamily("binomial"))),
    Fixture(
      "kmeans",
      Trained,
      _ => pipelineOf(new H2OKMeans("kmeans").setK(3).setSeed(42).setFeaturesCols(Array("AGE", "PSA", "VOL")))))

  val All: Seq[Fixture] = EstimatorFixtures ++ TrainedFixtures
}
