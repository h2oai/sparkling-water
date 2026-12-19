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

import java.io.File
import java.lang.reflect.InvocationTargetException
import java.nio.file.Files

import ai.h2o.sparkling.SparkOnlyTestContext
import com.google.gson.JsonObject
import org.apache.commons.io.FileUtils
import org.apache.spark.ml.param.Param
import org.junit.runner.RunWith
import org.scalatest.funsuite.AnyFunSuite
import org.scalatestplus.junit.JUnitRunner

import scala.util.Try

/**
  * A MOJO written by an older H2O-3 lacks the params and outputs added since, so every param of a generated MOJO model
  * must work with nothing set: it has a default, its getter returns it, a MOJO without outputs leaves it in place (also
  * under `spark.testing`), and the model saves and loads with it. Spark writes every default when it saves a model,
  * also of params that are set, so a param class that cannot encode its default breaks saving every model of the class.
  *
  * Covers every class `api-generation` writes to `scoring/src-gen` (a new one is picked up), with all of their params,
  * the hand-written ones they inherit included.
  */
@RunWith(classOf[JUnitRunner])
class GeneratedMOJOModelDefaultsTestSuite extends AnyFunSuite with SparkOnlyTestContext {

  private val generatedModelClasses: Seq[Class[_ <: H2OMOJOModel]] = {
    val sources = new File("scoring/src-gen/main/scala/ai/h2o/sparkling/ml/models").listFiles()
    assert(sources != null, "scoring/src-gen is missing; api-generation runs before compileScala")
    sources.toSeq
      .map(_.getName.stripSuffix(".scala"))
      .filter(_.endsWith("MOJOModel"))
      .sorted
      .map(name => Class.forName(s"ai.h2o.sparkling.ml.models.$name").asSubclass(classOf[H2OMOJOModel]))
  }

  /**
    * Params without a default, with the reason. Not H2O-3 params or outputs: the user's input, which a MOJO cannot lack.
    */
  private val withoutDefault: Map[String, String] = Map(
    "inputCol" -> "HasInputColOnMOJO (Word2Vec): set from the MOJO's first feature and by setInputCol, like Spark's")

  /** Any H2O-3 MOJO: the writer copies the file and the reader parses it, independently of the params. */
  private val anyMojo = new File("ml/src/test/resources/binom_model_prostate.mojo")

  private def freshInstance(modelClass: Class[_ <: H2OMOJOModel]): H2OMOJOModel = {
    modelClass.getConstructor(classOf[String]).newInstance(s"${modelClass.getSimpleName}_defaults")
  }

  /** NaN equals NaN, and arrays compare by content. */
  private def same(a: Any, b: Any): Boolean = (a, b) match {
    case (x: Double, y: Double) => java.lang.Double.compare(x, y) == 0
    case (x: Float, y: Float) => java.lang.Float.compare(x, y) == 0
    case (x: Array[_], y: Array[_]) => x.length == y.length && x.zip(y).forall { case (p, q) => same(p, q) }
    case _ => a == b
  }

  private def show(value: Any): String = value match {
    case array: Array[_] => array.map(show).mkString("Array(", ", ", ")")
    case other => String.valueOf(other)
  }

  /** The getter a user calls for the param, where it has one. */
  private def getterValue(model: H2OMOJOModel, param: Param[_]): Option[Any] = {
    Try(model.getClass.getMethod(s"get${param.name.capitalize}")).toOption.map { getter =>
      try getter.invoke(model)
      catch { case e: InvocationTargetException => throw e.getCause }
    }
  }

  /** Every param of the model, except those that have no default by design. */
  private def paramsWithDefault(model: H2OMOJOModel): Seq[Param[Any]] = {
    model.params.toSeq.filterNot(param => withoutDefault.contains(param.name)).map(_.asInstanceOf[Param[Any]])
  }

  test("the generated MOJO model classes are found") {
    assert(generatedModelClasses.size >= 16, generatedModelClasses.map(_.getSimpleName).mkString(", "))
    val paramClasses = generatedModelClasses.flatMap(freshInstance(_).params).map(_.getClass.getSimpleName).distinct
    info(
      s"${generatedModelClasses.size} classes, ${paramClasses.size} param classes: ${paramClasses.sorted.mkString(", ")}")
  }

  generatedModelClasses.foreach { modelClass =>
    val name = modelClass.getSimpleName

    test(s"$name: every param has a default, which its getter returns") {
      val model = freshInstance(modelClass)
      val failures = paramsWithDefault(model).flatMap { param =>
        if (!model.hasDefault(param)) {
          Seq(s"${param.name} (${param.getClass.getSimpleName}): no default")
        } else {
          Try(getterValue(model, param)).failed.toOption.map(e => s"${param.name}: getter threw $e").toSeq
        }
      }
      assert(failures.isEmpty, s"${failures.size} params of $name:\n${failures.mkString("\n")}")
    }

    test(s"$name: a MOJO without outputs leaves every param at its default") {
      // As a MOJO written before the outputs existed; under spark.testing (set by SparkOnlyTestContext) too.
      assert(System.getProperty("spark.testing") == "true")
      val model = freshInstance(modelClass)
      model.setOutputParameters(new JsonObject())
      val set = model.params.filter(model.isSet).map(_.name)
      assert(set.isEmpty, s"set without a value in the MOJO: ${set.mkString(", ")}")
    }

    test(s"$name: every default survives save and load") {
      val model = freshInstance(modelClass)
      // Param by param first, so that a param class that cannot encode its default is named.
      val encodingFailures = paramsWithDefault(model).filter(model.hasDefault(_)).flatMap { param =>
        val default = model.getOrDefault(param)
        Try(param.jsonDecode(param.jsonEncode(default))) match {
          case scala.util.Success(decoded) if same(default, decoded) => None
          case scala.util.Success(decoded) => Some(s"${param.name}: ${show(default)} decoded as ${show(decoded)}")
          case scala.util.Failure(e) => Some(s"${param.name} (${param.getClass.getSimpleName}) = ${show(default)}: $e")
        }
      }
      assert(
        encodingFailures.isEmpty,
        s"${encodingFailures.size} defaults of $name:\n${encodingFailures.mkString("\n")}")

      val dir = Files.createTempDirectory(s"sw-defaults-$name").toFile
      try {
        val path = new File(dir, "model").getAbsolutePath
        new H2OMOJOWriter(model, anyMojo.getAbsolutePath).save(path)
        val loaded = H2OMOJOModel.load(path)
        assert(loaded.getClass == modelClass)
        val failures = paramsWithDefault(model).flatMap { param =>
          val loadedParam = loaded.getParam(param.name)
          val expected = model.getOrDefault(param)
          Try {
            val actual = loaded.getOrDefault(loadedParam)
            val viaGetter = getterValue(loaded, loadedParam).getOrElse(actual)
            if (same(expected, actual) && same(expected, viaGetter)) None
            else
              Some(s"${param.name} (${param.getClass.getSimpleName}): ${show(expected)} came back as ${show(actual)}")
          }.recover { case e => Some(s"${param.name} (${param.getClass.getSimpleName}): $e") }.get.toSeq
        }
        assert(failures.isEmpty, s"${failures.size} params of $name:\n${failures.mkString("\n")}")
      } finally {
        FileUtils.deleteDirectory(dir)
      }
    }
  }
}
