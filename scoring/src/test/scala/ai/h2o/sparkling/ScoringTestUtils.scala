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

import ai.h2o.sparkling.ml.models.H2OMOJOModel
import ai.h2o.sparkling.utils.DataFrameSerializationWrappers.{DataFrameArraySerializationWrapper, DataFrameSerializationWrapper}
import org.apache.spark.ml.linalg.Vector
import org.apache.spark.ml.param.Params
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}

import scala.collection.JavaConverters._

/**
  * Spark-only test helpers for scoring suites, which must not depend on `core` and its `TestUtils`. The `ml` suites use
  * them too, through the scoring test jar.
  */
object ScoringTestUtils {

  /** Same schema and the same rows. */
  def assertDataFramesAreIdentical(expected: DataFrame, produced: DataFrame): Unit = {
    assert(expected.schema == produced.schema, s"Schemas differ: ${expected.schema} vs ${produced.schema}")
    assertSameRows(expected, produced)
  }

  /**
    * The same rows with the same multiplicities (both-way `exceptAll`), under schemas that may differ in nullability
    * only: Parquet, for one, reads every nested field back as nullable.
    */
  def assertSameRows(expected: DataFrame, produced: DataFrame): Unit = {
    assert(
      nullable(expected.schema) == nullable(produced.schema),
      s"Schemas differ beyond nullability: ${expected.schema} vs ${produced.schema}")
    val missing = expected.exceptAll(produced).count()
    val extra = produced.exceptAll(expected).count()
    assert(missing == 0 && extra == 0, s"$missing expected rows are missing and $extra produced rows are extra.")
  }

  /**
    * How far a stored floating-point value may be from the produced one, relative to the larger of the two and to 1.
    * The differences this allows for are in the last bit; a wrong prediction is off by many orders of magnitude more.
    */
  val RoundingTolerance = 1e-12

  /**
    * The same rows with the same multiplicities, where floating-point values may differ by rounding: every expected
    * row is paired with a produced row of its own. For output stored
    * on another machine: the JIT computes `exp` and `log` with CPU-specific intrinsics, whose results differ in the
    * last bit between x86-64 and arm64, so a probability stored on one is not reproduced bit for bit on the other.
    * Everything that is not a floating-point value must be equal, and so must the schemas, up to nullability.
    */
  def assertSameRowsUpToRounding(expected: DataFrame, produced: DataFrame): Unit = {
    assert(
      nullable(expected.schema) == nullable(produced.schema),
      s"Schemas differ beyond nullability: ${expected.schema} vs ${produced.schema}")
    val expectedRows = expected.collect()
    val producedRows = produced.collect()
    def same(e: Int, p: Int): Boolean =
      roundingError(expectedRows(e), producedRows(p)).exists(_ <= RoundingTolerance)
    // A maximum matching (augmenting paths), not the first fit: a row within the tolerance of two candidates must not
    // take the only candidate of another row, or the outcome would depend on the order of the rows.
    val expectedOf = Array.fill(producedRows.length)(-1)
    def pair(e: Int, visited: scala.collection.mutable.Set[Int]): Boolean = producedRows.indices.exists { p =>
      val free = !visited(p) && same(e, p) && {
        visited += p
        expectedOf(p) < 0 || pair(expectedOf(p), visited)
      }
      if (free) expectedOf(p) = e
      free
    }
    val missing = expectedRows.indices
      .filterNot(pair(_, scala.collection.mutable.Set.empty[Int]))
      .map(expectedRows(_))
    val extra = producedRows.indices.filter(expectedOf(_) < 0).map(producedRows(_))
    def closest(row: Row): String = {
      val candidates = extra.flatMap(candidate => roundingError(row, candidate).map(_ -> candidate))
      if (candidates.isEmpty) {
        s"The first missing row differs from every extra row in more than floating-point values: $row"
      } else {
        val (error, candidate) = candidates.minBy(_._1)
        s"The first missing row is off by $error (tolerance $RoundingTolerance) from the closest extra row: " +
          s"$row vs $candidate"
      }
    }
    assert(
      missing.isEmpty && extra.isEmpty,
      s"${missing.length} expected rows are missing and ${extra.length} produced rows are extra." +
        missing.headOption.map(row => s" ${closest(row)}").getOrElse(""))
  }

  /**
    * The largest difference between the floating-point values of two rows (or of two values of a row), each relative
    * to the larger magnitude of the pair and to 1; `None` if they differ in anything else.
    */
  private def roundingError(expected: Any, produced: Any): Option[Double] = (expected, produced) match {
    case (e: Double, p: Double) => Some(relativeDifference(e, p))
    case (e: Float, p: Float) => Some(relativeDifference(e.toDouble, p.toDouble))
    case (e: Row, p: Row) => largestRoundingError(e.toSeq, p.toSeq)
    case (e: Vector, p: Vector) => largestRoundingError(e.toArray, p.toArray)
    case (e: scala.collection.Seq[_], p: scala.collection.Seq[_]) => largestRoundingError(e, p)
    case (e: Array[_], p: Array[_]) => largestRoundingError(e, p)
    case (e: scala.collection.Map[_, _], p: scala.collection.Map[_, _]) =>
      val keys = e.keys.toSeq
      if (e.keySet != p.keySet) None
      else largestRoundingError(keys.map(e(_)), keys.map(p.asInstanceOf[scala.collection.Map[Any, Any]](_)))
    case (e, p) => if (e == p) Some(0.0) else None
  }

  private def relativeDifference(expected: Double, produced: Double): Double = {
    if (expected == produced || (expected.isNaN && produced.isNaN)) 0.0
    else if (expected.isNaN || produced.isNaN || expected.isInfinite || produced.isInfinite) Double.PositiveInfinity
    else math.abs(expected - produced) / math.max(1.0, math.max(math.abs(expected), math.abs(produced)))
  }

  private def largestRoundingError(
      expected: scala.collection.Seq[Any],
      produced: scala.collection.Seq[Any]): Option[Double] = {
    if (expected.length != produced.length) None
    else {
      expected.zip(produced).foldLeft(Option(0.0)) {
        case (largest, (e, p)) => largest.flatMap(soFar => roundingError(e, p).map(math.max(soFar, _)))
      }
    }
  }

  /** The same parameters and the same cross-validation models, recursively. */
  def assertSameModel(expected: H2OMOJOModel, actual: H2OMOJOModel): Unit = {
    assertSameParams(expected, actual)
    val expectedChildren = Option(expected.getCrossValidationModels()).getOrElse(Seq.empty)
    val actualChildren = Option(actual.getCrossValidationModels()).getOrElse(Seq.empty)
    assert(actualChildren.map(_.uid) == expectedChildren.map(_.uid))
    expectedChildren.zip(actualChildren).foreach { case (e, a) => assertSameModel(e, a) }
  }

  /**
    * The same class and, for every parameter of `expected` except `ignored`, the same value (explicitly set or default).
    * Values are compared structurally: DataFrames by rows and by schema up to nullability, nested `Params`
    * recursively, arrays and maps element by element.
    */
  def assertSameParams(expected: Params, actual: Params, ignored: Set[String] = Set.empty): Unit = {
    assert(actual.getClass == expected.getClass, s"${actual.getClass} vs ${expected.getClass}")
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
    // DataFrame params are stored as JSON and read back through `spark.read.json`, which makes every field nullable.
    case (e: DataFrame, a: DataFrame) => assertSameRows(e, a)
    case (e: Params, a: Params) => assertSameParams(e, a)
    case (e: Array[_], a: Array[_]) =>
      assert(e.length == a.length, s"$name: ${e.length} vs ${a.length} elements")
      e.zip(a).zipWithIndex.foreach { case ((x, y), i) => assertSameValue(s"$name[$i]", x, y) }
    case (e: java.util.Map[_, _], a: java.util.Map[_, _]) => assertSameValue(name, e.asScala.toMap, a.asScala.toMap)
    case (e: Map[_, _], a: Map[_, _]) =>
      assert(e.keySet == a.keySet, s"$name: keys ${e.keySet} vs ${a.keySet}")
      e.keys.foreach(key => assertSameValue(s"$name[$key]", e(key), a.asInstanceOf[Map[Any, Any]](key)))
    case (e: Double, a: Double) => assert(e == a || (e.isNaN && a.isNaN), s"$name: $e vs $a")
    case (e: Float, a: Float) => assert(e == a || (e.isNaN && a.isNaN), s"$name: $e vs $a")
    case (e, a) => assert(e == a, s"$name: $e (${classOf(e)}) vs $a (${classOf(a)})")
  }

  private def classOf(value: Any): String = Option(value).map(_.getClass.getName).getOrElse("null")

  private def nullable(dataType: DataType): DataType = dataType match {
    case StructType(fields) =>
      StructType(fields.map(field => field.copy(dataType = nullable(field.dataType), nullable = true)))
    case ArrayType(elementType, _) => ArrayType(nullable(elementType), containsNull = true)
    case MapType(keyType, valueType, _) => MapType(nullable(keyType), nullable(valueType), valueContainsNull = true)
    case other => other
  }
}
