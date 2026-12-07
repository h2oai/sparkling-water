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
import org.apache.spark.ml.param.Params
import org.apache.spark.sql.DataFrame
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
