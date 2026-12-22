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

package ai.h2o.sparkling

import ai.h2o.sparkling.ScoringTestUtils.{RoundingTolerance, assertSameRowsUpToRounding}
import org.apache.spark.ml.linalg.{Vectors, SQLDataTypes}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types._
import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.junit.JUnitRunner

import scala.collection.JavaConverters._

/** `assertSameRowsUpToRounding` must absorb a difference in the last bit of a floating-point value, and nothing else. */
@RunWith(classOf[JUnitRunner])
class ScoringTestUtilsTestSuite extends AnyFunSuite with SparkOnlyTestContext {

  private val schema = StructType(
    Seq(
      StructField("id", IntegerType),
      StructField("label", StringType),
      StructField(
        "prediction",
        StructType(
          Seq(
            StructField("p0", DoubleType),
            StructField("contributions", ArrayType(FloatType)),
            StructField("probabilities", MapType(StringType, DoubleType))))),
      StructField("features", SQLDataTypes.VectorType)))

  private def row(
      id: Int,
      p0: Double,
      label: String = "a",
      contribution: Float = 0.25f,
      probability: Double = 0.75,
      feature: Double = 3.5): Row = {
    Row(
      id,
      label,
      Row(p0, Seq(contribution, 1.5f), Map("yes" -> probability, "no" -> 0.25)),
      Vectors.dense(feature, 1.0))
  }

  private def frame(rows: Row*): DataFrame = spark.createDataFrame(rows.asJava, schema)

  private def assertDiffer(expected: DataFrame, produced: DataFrame, message: String): Unit = {
    val error = intercept[AssertionError](assertSameRowsUpToRounding(expected, produced))
    assert(error.getMessage.contains(message), error.getMessage)
  }

  private val oneMissingOneExtra = "1 expected rows are missing and 1 produced rows are extra."

  test("rows that differ in the last bit of a floating-point value are the same, in any order") {
    val p0 = 0.588540918225848
    val expected = frame(row(1, p0), row(2, 0.1, probability = 0.411459081774152, feature = 1e9))
    val produced =
      frame(
        row(2, 0.1, probability = Math.nextUp(0.411459081774152), feature = Math.nextDown(1e9)),
        row(1, Math.nextDown(p0)))
    assertSameRowsUpToRounding(expected, produced)
  }

  test("NaN equals NaN, and no number") {
    assertSameRowsUpToRounding(frame(row(1, Double.NaN)), frame(row(1, Double.NaN)))
    assertDiffer(frame(row(1, Double.NaN)), frame(row(1, 0.5)), oneMissingOneExtra)
    assertDiffer(frame(row(1, Double.PositiveInfinity)), frame(row(1, Double.MaxValue)), oneMissingOneExtra)
  }

  test("a floating-point value off by more than the tolerance is a different row") {
    val offBy = 10 * RoundingTolerance
    assertDiffer(frame(row(1, 0.5)), frame(row(1, 0.5 + offBy)), oneMissingOneExtra)
    assertDiffer(frame(row(1, 0.5)), frame(row(1, 0.5, probability = 0.75 + offBy)), oneMissingOneExtra)
    assertDiffer(frame(row(1, 0.5)), frame(row(1, 0.5, contribution = Math.nextUp(0.25f))), oneMissingOneExtra)
    assertDiffer(frame(row(1, 0.5)), frame(row(1, 0.5, feature = 3.5 * (1 + offBy))), oneMissingOneExtra)
    assertDiffer(frame(row(1, 0.5)), frame(row(1, 0.5 + offBy)), "tolerance")
  }

  test("a value that is not floating-point must be equal") {
    assertDiffer(frame(row(1, 0.5)), frame(row(2, 0.5)), oneMissingOneExtra)
    assertDiffer(frame(row(1, 0.5)), frame(row(1, 0.5, label = "b")), "more than floating-point values")
    assertDiffer(frame(row(1, 0.5)), frame(row(1, 0.5, label = null)), oneMissingOneExtra)
  }

  test("rows are compared with their multiplicities") {
    assertSameRowsUpToRounding(frame(row(1, 0.5), row(1, 0.5)), frame(row(1, 0.5), row(1, Math.nextUp(0.5))))
    assertDiffer(frame(row(1, 0.5), row(1, 0.5)), frame(row(1, 0.5), row(2, 0.5)), oneMissingOneExtra)
    assertDiffer(frame(row(1, 0.5)), frame(row(1, 0.5), row(1, 0.5)), "0 expected rows are missing and 1 produced rows")
  }

  test("rows within the tolerance of more than one candidate are paired in any order") {
    // 0.0 is within the tolerance of both produced values, 1.5e-12 of the first one only.
    val expected = Seq(row(1, 0.0), row(1, 1.5 * RoundingTolerance))
    val produced = Seq(row(1, 0.75 * RoundingTolerance), row(1, -0.75 * RoundingTolerance))
    assertSameRowsUpToRounding(frame(expected: _*), frame(produced: _*))
    assertSameRowsUpToRounding(frame(expected: _*), frame(produced.reverse: _*))
    assertSameRowsUpToRounding(frame(expected.reverse: _*), frame(produced: _*))
    assertDiffer(
      frame(expected: _*),
      frame(row(1, -0.75 * RoundingTolerance), row(1, -0.75 * RoundingTolerance)),
      oneMissingOneExtra)
  }

  test("schemas may differ in nullability only") {
    val notNullable = StructType(schema.fields.map(_.copy(nullable = false)))
    assertSameRowsUpToRounding(frame(row(1, 0.5)), spark.createDataFrame(Seq(row(1, 0.5)).asJava, notNullable))
    val renamed = StructType(schema.fields.updated(1, StructField("name", StringType)))
    val error = intercept[AssertionError] {
      assertSameRowsUpToRounding(frame(row(1, 0.5)), spark.createDataFrame(Seq(row(1, 0.5)).asJava, renamed))
    }
    assert(error.getMessage.contains("Schemas differ beyond nullability"))
  }
}
