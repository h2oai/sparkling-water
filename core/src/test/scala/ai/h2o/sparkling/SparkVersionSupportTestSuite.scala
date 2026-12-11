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

import ai.h2o.sparkling.SparkVersionSupport._
import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.junit.JUnitRunner

@RunWith(classOf[JUnitRunner])
class SparkVersionSupportTestSuite extends AnyFunSuite {

  private val statuses: Map[String, Status] =
    Map("3.0" -> Unsupported(sinceSWVersion = "3.48.0.1-1"), "3.1" -> Deprecated(removedInSWVersion = "3.50.0.1-1"))

  test("a Spark minor that is not listed is supported") {
    assert(status("3.5.1", statuses) == Supported)
    assert(suffix(Supported) == "")
    assert(warning("3.5.1", Supported).isEmpty)
  }

  test("the status is looked up by the Spark minor, ignoring the patch and any suffix") {
    assert(status("3.0.3", statuses) == Unsupported("3.48.0.1-1"))
    assert(status("3.1.2-SNAPSHOT", statuses) == Deprecated("3.50.0.1-1"))
    assert(status("3.10.0", statuses) == Supported)
  }

  test("a deprecated Spark minor gets a suffix and a warning naming the removal release") {
    val deprecated = status("3.1.2", statuses)
    assert(suffix(deprecated) == " (deprecated)")
    assert(
      warning("3.1.2", deprecated).contains(
        "Apache Spark 3.1.2 is deprecated and the support will be removed in the Sparkling Water version 3.50.0.1-1."))
  }

  test("an unsupported Spark minor gets a suffix and a warning naming the first release without support") {
    val unsupported = status("3.0.3", statuses)
    assert(suffix(unsupported) == " (unsupported)")
    assert(
      warning("3.0.3", unsupported).contains(
        "Apache Spark 3.0.3 is unsupported since the Sparkling Water version 3.48.0.1-1."))
  }

  test("no Spark minor is deprecated or unsupported in this release") {
    assert(SparkVersionSupport.statuses.isEmpty)
  }
}
