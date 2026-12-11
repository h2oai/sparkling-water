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
package ai.h2o.sparkling.utils

import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.junit.JUnitRunner

@RunWith(classOf[JUnitRunner])
class DataFrameSerializerTestSuite extends AnyFunSuite {

  test("forClassName creates an instance of the named serializer") {
    val serializer = DataFrameSerializer.forClassName(classOf[JSONDataFrameSerializer].getName)
    assert(serializer.isInstanceOf[JSONDataFrameSerializer])
  }

  test("forClassName fails for an unknown class") {
    assertThrows[ClassNotFoundException](DataFrameSerializer.forClassName("no.such.Serializer"))
  }

  test("forClassName fails for a class that is not a DataFrameSerializer") {
    assertThrows[ClassCastException](DataFrameSerializer.forClassName(classOf[java.util.ArrayList[_]].getName))
  }
}
