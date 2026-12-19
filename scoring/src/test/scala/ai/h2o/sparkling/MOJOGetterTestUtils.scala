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

import java.lang.reflect.{InvocationTargetException, Method, Modifier}

import ai.h2o.sparkling.ml.models.H2OMOJOModel
import org.apache.spark.ml.param.Params
import org.apache.spark.sql.DataFrame

/**
  * Calls every public no-argument getter of a model, the way a user or the Python and R wrappers (which delegate each
  * getter to the JVM object) would. A model loaded from an older Sparkling Water or H2O-3 lacks the params and outputs
  * added since; their getters must return a defined default instead of throwing.
  */
object MOJOGetterTestUtils {

  /**
    * Getters that are not called, with the reason. Getters that take arguments are never called; no getter of a MOJO
    * model needs a running H2O cluster.
    */
  val ExcludedGetters: Map[String, String] = Map("getClass" -> "java.lang.Object, not a model getter")

  /**
    * `get<Category>PredictionSchema()` is mixed into every MOJO model but describes the output of one model category
    * only, and throws by design for the others; it is called only on a model of its category.
    */
  private val CategoryPredictionSchema = "get(\\w+)PredictionSchema".r

  private def appliesTo(model: AnyRef, getterName: String): Boolean = (model, getterName) match {
    case (mojoModel: H2OMOJOModel, CategoryPredictionSchema(category)) =>
      Option(mojoModel.getModelCategory()).exists(_.startsWith(category))
    case _ => true
  }

  /** Public no-argument `get*` methods, one per name (covariant overrides add bridge methods of the same name). */
  def getters(model: AnyRef): Seq[Method] = {
    model.getClass.getMethods.toSeq
      .filter(method => method.getName.startsWith("get") && !method.getName.contains("$"))
      .filter(method => method.getParameterCount == 0 && !Modifier.isStatic(method.getModifiers))
      .filterNot(method => ExcludedGetters.contains(method.getName))
      .filter(method => appliesTo(model, method.getName))
      .groupBy(_.getName)
      .values
      .map(_.head)
      .toSeq
      .sortBy(_.getName)
  }

  /**
    * Calls every getter of `model`, and recursively of the metrics objects and cross-validation models it returns.
    * Returned DataFrames are collected, so a value that cannot be read back fails too.
    *
    * @return one line `<path>.<getter>(): <exception>` per getter that threw, empty when all of them returned.
    */
  def failingGetters(model: AnyRef, path: String): Seq[String] = {
    getters(model).flatMap { getter =>
      val name = s"$path.${getter.getName}()"
      try {
        getter.invoke(model) match {
          case dataFrame: DataFrame =>
            dataFrame.collect()
            Seq.empty
          case metrics: Params if !metrics.isInstanceOf[H2OMOJOModel] => failingGetters(metrics, name)
          case models: Seq[_] if getter.getName == "getCrossValidationModels" =>
            models.zipWithIndex.flatMap { case (child, i) => failingGetters(child.asInstanceOf[AnyRef], s"$name[$i]") }
          case _ => Seq.empty
        }
      } catch {
        case e: InvocationTargetException => Seq(s"$name: ${e.getCause}")
        case e: Throwable => Seq(s"$name: $e")
      }
    }
  }

  /** Fails with every getter that threw, so one run lists all of them. */
  def assertAllGettersReturn(model: AnyRef, path: String): Unit = {
    val failures = failingGetters(model, path)
    assert(failures.isEmpty, s"${failures.size} getters threw:\n${failures.mkString("\n")}")
  }
}
