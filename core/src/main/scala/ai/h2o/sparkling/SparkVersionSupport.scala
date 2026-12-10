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

/**
  * Runtime support status of Spark minor versions, reported when H2OContext starts.
  *
  * Invariant: a Spark minor has exactly one status; minors not listed in `statuses` are supported.
  * The same table lives in py-scoring `ai/h2o/sparkling/SparkVersionSupport.py`; keep both in sync.
  */
private[sparkling] object SparkVersionSupport {

  sealed trait Status
  case object Supported extends Status
  final case class Deprecated(removedInSWVersion: String) extends Status
  final case class Unsupported(sinceSWVersion: String) extends Status

  /** Spark minor (e.g. "3.0") -> status. Add an entry to deprecate or drop a Spark minor. */
  val statuses: Map[String, Status] = Map.empty

  def sparkMinor(sparkVersion: String): String = sparkVersion.split('.').take(2).mkString(".")

  def status(sparkVersion: String, statuses: Map[String, Status] = statuses): Status =
    statuses.getOrElse(sparkMinor(sparkVersion), Supported)

  def suffix(status: Status): String = status match {
    case Supported => ""
    case Deprecated(_) => " (deprecated)"
    case Unsupported(_) => " (unsupported)"
  }

  def warning(sparkVersion: String, status: Status): Option[String] = status match {
    case Supported => None
    case Deprecated(removedIn) =>
      Some(
        s"Apache Spark $sparkVersion is deprecated and the support will be removed in the Sparkling Water version " +
          s"$removedIn.")
    case Unsupported(since) =>
      Some(s"Apache Spark $sparkVersion is unsupported since the Sparkling Water version $since.")
  }
}
