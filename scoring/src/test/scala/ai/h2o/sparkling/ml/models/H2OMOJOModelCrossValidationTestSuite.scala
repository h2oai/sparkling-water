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

import ai.h2o.sparkling.SparkOnlyTestContext
import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.junit.JUnitRunner

/** Runs on the scoring test classpath, which, like the scoring package, has no `api-generation`. */
@RunWith(classOf[JUnitRunner])
class H2OMOJOModelCrossValidationTestSuite extends AnyFunSuite with SparkOnlyTestContext {

  test("The cross-validation metrics summary carries Sparkling Water metric names") {
    val model =
      H2OMOJOModel.createFromMojo(this.getClass.getClassLoader.getResourceAsStream("gbm_cv.mojo"), "gbm_cv.mojo")

    val metrics = model.getCrossValidationMetricsSummary().select("metric").collect().map(_.getString(0)).toSet

    assert(metrics.contains("AUC"))
    assert(metrics.contains("PRAUC"))
  }
}
