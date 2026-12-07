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

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}

/** Spark-only test helpers for scoring suites, which must not depend on `core` and its `TestUtils`. */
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

  private def nullable(dataType: DataType): DataType = dataType match {
    case StructType(fields) =>
      StructType(fields.map(field => field.copy(dataType = nullable(field.dataType), nullable = true)))
    case ArrayType(elementType, _) => ArrayType(nullable(elementType), containsNull = true)
    case MapType(keyType, valueType, _) => MapType(nullable(keyType), nullable(valueType), valueContainsNull = true)
    case other => other
  }
}
