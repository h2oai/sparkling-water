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

package ai.h2o.sparkling.api.generation.scala

import ai.h2o.sparkling.api.generation.common._
import ai.h2o.sparkling.api.generation.scala.ParametersTemplate.resolveParameterConstructorMethodType

object MOJOModelTemplate
  extends ((AlgorithmSubstitutionContext, ParameterSubstitutionContext, ModelOutputSubstitutionContext) => String)
  with ParametersTemplateBase
  with ScalaEntityTemplate
  with ParameterResolver
  with OutputResolver {

  def apply(
      algorithmSubstitutionContext: AlgorithmSubstitutionContext,
      parameterSubstitutionContext: ParameterSubstitutionContext,
      outputSubstitutionContext: ModelOutputSubstitutionContext): String = {

    val parameters = resolveParameters(parameterSubstitutionContext)
      .filterNot(parameter =>
        IgnoredParameters.ignoredInMOJOs(algorithmSubstitutionContext.entityName).contains(parameter.h2oName))

    val outputs = resolveOutputs(outputSubstitutionContext)
      .filterNot(output => IgnoredOutputs.all(algorithmSubstitutionContext.entityName).contains(output.h2oName))
      .filterNot(output => IgnoredOutputs.ignoredTypes(output.dataType.getSimpleName))

    val explicitFieldImplementations = parameterSubstitutionContext.explicitFields.flatMap(_.mojoImplementation) ++
      parameterSubstitutionContext.deprecatedFields.flatMap(_.mojoImplementation)

    val specificMetricsClass = algorithmSubstitutionContext.specificMetricsClass
    val metricsClass = specificMetricsClass.getOrElse("H2OMetrics")
    val generalMetricsImport = if (specificMetricsClass.isEmpty && outputs.exists(isMetricsOutput)) {
      Seq("ai.h2o.sparkling.ml.metrics.H2OMetrics")
    } else {
      Seq.empty
    }

    val imports = Seq(
      "com.google.gson.JsonObject",
      "ai.h2o.sparkling.ml.params.ParameterConstructorMethods",
      "hex.genmodel.MojoModel",
      "org.apache.spark.expose.Logging",
      "ai.h2o.sparkling.utils.DataFrameSerializationWrappers._") ++
      explicitFieldImplementations.map(explicitField => s"ai.h2o.sparkling.ml.params.$explicitField") ++
      specificMetricsClass.map(metrics => s"ai.h2o.sparkling.ml.metrics.$metrics") ++
      generalMetricsImport

    val parents = Seq(
      algorithmSubstitutionContext.algorithmType
        .replace("WithFoldColumn", "")
        .replace("Algorithm", "MOJOModel(uid)")
        .replace("Estimator", "MOJOModel")
        .replaceFirst("Base$", "MOJOBase"),
      "ParameterConstructorMethods",
      "Logging") ++ explicitFieldImplementations

    val entityName = algorithmSubstitutionContext.entityName
    val entityParameters = "(override val uid: String)"

    val entitySubstitutionContext = EntitySubstitutionContext(
      algorithmSubstitutionContext.namespace,
      algorithmSubstitutionContext.entityName,
      parents,
      imports,
      parameters = entityParameters)

    val mojoClass = generateEntity(entitySubstitutionContext, "class") {
      s"""  //
         |  // Parameter definitions
         |  //
         |${generateParameterDefinitions(parameters)}
         |
         |  //
         |  // Output definitions
         |  //
         |${generateOutputDefinitions(outputs)}
         |
         |  //
         |  // Default values: what the getters return when the MOJO lacks the parameter or output (a MOJO written by an
         |  // H2O-3 version that predates it). A parameter defaults to its estimator default.
         |  //
         |${generateDefaultValues(parameters, outputs)}
         |
         |  //
         |  // Getters
         |  //
         |${generateGetters(parameters)}
         |
         |  //
         |  // Output Getters
         |  //
         |${generateOutputGetters(outputs, metricsClass)}
         |
         |  override private[sparkling] def setSpecificParams(h2oMojo: MojoModel): Unit = {
         |    super.setSpecificParams(h2oMojo)
         |    try {
         |      val h2oParameters = h2oMojo._modelAttributes.getModelParameters()
         |      val h2oParametersMap = h2oParameters.map(i => i.name -> i.actual_value).toMap
         |
         |${generateParameterAssignments(parameters)}
         |    } catch {
         |      case e: Throwable => logError("An error occurred during a try to access H2O MOJO parameters.", e)
         |    }
         |  }
         |
         |  override private[sparkling] def setOutputParameters(outputSection: JsonObject): Unit = {
         |${generateOutputParameterAssignments(outputs)}
         |  }
         |
         |${generateMetricsOverrides(algorithmSubstitutionContext.specificMetricsClass)}""".stripMargin
    }

    checkDefaults(entityName, mojoClass, defaultValues(parameters, outputs).toMap)

    val mojoObject = s"object $entityName extends H2OSpecificMOJOLoader[$entityName]"

    s"""$mojoClass
       |$mojoObject
     """.stripMargin
  }

  def generateParameterAssignments(parameters: Seq[Parameter]): String = {
    parameters
      .map { parameter =>
        val h2oName = parameter.h2oName
        val swName = parameter.swName
        val value = parameter.dataType.getSimpleName match {
          case "boolean" => "value.asInstanceOf[java.lang.Boolean].booleanValue()"
          case "byte" => "value.asInstanceOf[java.lang.Byte].byteValue()"
          case "short" => "value.asInstanceOf[java.lang.Short].shortValue()"
          case "int" => "value.asInstanceOf[java.lang.Integer].intValue()"
          case "long" => "value.asInstanceOf[java.lang.Long].longValue()"
          case "float" => "value.asInstanceOf[java.lang.Float].floatValue()"
          case "double" => "value.asInstanceOf[java.lang.Double].doubleValue()"
          case "float[]" =>
            """if (value.isInstanceOf[Array[Double]]) {
              |            value.asInstanceOf[Array[Double]].map(_.toFloat)
              |          } else {
              |            value
              |          }""".stripMargin
          case "ColSpecifierV3" =>
            "if (value == null) null " +
              "else value.asInstanceOf[hex.genmodel.attributes.parameters.ColumnSpecifier].getColumnName()"
          case _ if parameter.dataType.isArray && parameter.dataType.getComponentType.isEnum =>
            "if (value == null) null else value.asInstanceOf[Array[AnyRef]].map(_.toString)"
          case _ => "value"
        }
        s"""      try {
           |        h2oParametersMap.get("$h2oName").foreach { value =>
           |          val convertedValue = $value
           |          set("$swName", convertedValue)
           |        }
           |      } catch {
           |        case e: Throwable =>
           |          logWarning("An error occurred during setting up the '$swName' parameter. The method " +
           |          "get${swName.capitalize}() on the MOJO model object won't be able to provide the actual value.", e)
           |      }""".stripMargin
      }
      .mkString("\n\n")
  }

  def generateOutputDefinitions(outputs: Seq[Parameter]): String = {
    outputs
      .map {
        case output if isMetricsOutput(output) =>
          val comment = if (output.comment.endsWith(".")) output.comment else output.comment + "."
          s"""  protected val ${output.swName} = mapStringDoubleParam(
             |    name = "${output.swName}",
             |    doc = \"\"\"$comment The metrics of the Double type represented as a map.\"\"\")
             |
             |  protected val ${metricsObjectName(output)} = nullableMetricsParam(
             |    name = "${metricsObjectName(output)}",
             |    doc = \"\"\"$comment The metrics in a strongly typed object.\"\"\")""".stripMargin
        case output => generateParameterDefinitions(Seq(output))
      }
      .mkString("\n\n")
  }

  def generateOutputGetters(outputs: Seq[Parameter], metricsClass: String): String = {
    outputs
      .map {
        case output if isMetricsOutput(output) =>
          val objectName = metricsObjectName(output)
          s"""  def get${output.swName.capitalize}(): Map[String, Double] = $$(${output.swName})
             |
             |  def get${objectName.capitalize}(): $metricsClass = {
             |    val value = $$($objectName)
             |    if (value == null) null else value.asInstanceOf[$metricsClass]
             |  }""".stripMargin
        case output => generateGetters(Seq(output))
      }
      .mkString("\n\n")
  }

  def generateOutputParameterAssignments(outputs: Seq[Parameter]): String = {
    outputs
      .map {
        case output if isMetricsOutput(output) => generateMetricsOutputAssignment(output)
        case output => generateOutputParameterAssignment(output)
      }
      .mkString("\n\n")
  }

  private def generateMetricsOutputAssignment(output: Parameter): String = {
    val h2oName = output.h2oName
    val swName = output.swName
    val objectName = metricsObjectName(output)
    s"""      if (outputSection.has("$h2oName")) {
       |        try {
       |          set("$swName", extractMetrics(outputSection, "$h2oName"))
       |          set("$objectName", extractMetricsObject(outputSection, "$h2oName"))
       |        } catch {
       |          case e: Throwable if System.getProperty("spark.testing", "false") != "true" =>
       |            logWarning("An error occurred during setting up the '$swName' parameter. The methods " +
       |              "get${swName.capitalize}() and get${objectName.capitalize}() on the MOJO model object won't be " +
       |              "able to provide the actual value.", e)
       |        }
       |      } else {
       |        onMissingOutput("$h2oName")
       |      }""".stripMargin
  }

  private def generateOutputParameterAssignment(output: Parameter): String = {
    val h2oName = output.h2oName
    val swName = output.swName
    val value = output.dataType.getSimpleName match {
      case "boolean" => s"""outputSection.get("$h2oName").getAsBoolean()"""
      case "byte" => s"""outputSection.get("$h2oName").getAsByte()"""
      case "short" => s"""outputSection.get("$h2oName").getAsShort()"""
      case "int" => s"""outputSection.get("$h2oName").getAsInt()"""
      case "long" => s"""outputSection.get("$h2oName").getAsLong()"""
      case "float" => s"""outputSection.get("$h2oName").getAsFloat()"""
      case "double" => s"""outputSection.get("$h2oName").getAsDouble()"""
      case "double[]" => s"""jsonFieldToDoubleArray(outputSection, "$h2oName")"""
      case "TwoDimTableV3" => s"""toWrapper(jsonFieldToDataFrame(outputSection, "$h2oName"))"""
    }
    s"""      if (outputSection.has("$h2oName")) {
           |        try {
           |          val extractedValue = $value
           |          set("$swName", extractedValue)
           |        } catch {
           |          case e: Throwable if System.getProperty("spark.testing", "false") != "true" =>
           |            logWarning("An error occurred during setting up the '$swName' parameter. The method " +
           |              "get${swName.capitalize}() on the MOJO model object won't be able to provide the actual value.", e)
           |        }
           |      } else {
           |        onMissingOutput("$h2oName")
           |      }""".stripMargin
  }

  def generateDefaultValues(parameters: Seq[Parameter], outputs: Seq[Parameter]): String = {
    val defaults = defaultValues(parameters, outputs)
    if (defaults.isEmpty) {
      ""
    } else {
      defaults.map { case (swName, value) => s"    $swName -> $value" }.mkString("  setDefault(\n", ",\n", ")")
    }
  }

  /** The default of every param the class defines, as Scala source: the param name and its value. */
  def defaultValues(parameters: Seq[Parameter], outputs: Seq[Parameter]): Seq[(String, String)] = {
    parameters.map(parameter => parameter.swName -> stringifyDefault(parameter.defaultValue)) ++
      outputs.flatMap {
        // As H2OMOJOModel's trainingMetrics and trainingMetricsObject: an empty map (the Python getter rejects null)
        // and no object.
        case output if isMetricsOutput(output) =>
          Seq(output.swName -> "Map.empty[String, Double]", metricsObjectName(output) -> "null")
        case output => Seq(output.swName -> outputDefault(output))
      }
  }

  /**
    * Fails the generation unless every param that the generated class defines has a default its param class can save.
    * A getter of a param without a default throws on a MOJO that lacks the value, such as one written by an older
    * H2O-3. Spark saves every default with the model, also of params that are set, and only the nullable param classes
    * encode `null`; any other param class with a `null` default breaks saving every model of the class. The check reads
    * the generated source, so it covers every param definition, however it was generated.
    */
  private def checkDefaults(entityName: String, source: String, defaults: Map[String, String]): Unit = {
    val definitions =
      """(?m)^  protected val (\w+) = (\w+)\(""".r.findAllMatchIn(source).map(m => (m.group(1), m.group(2)))
    val problems = definitions.toSeq.flatMap {
      case (name, constructor) if !defaults.contains(name) =>
        Some(s"$name ($constructor) has no default; add it to defaultValues.")
      case (name, constructor) if defaults(name) == "null" && !constructor.startsWith("nullable") =>
        Some(s"$name defaults to null, which $constructor cannot save; use a nullable param or a non-null default.")
      case _ => None
    }
    if (problems.nonEmpty) {
      throw new IllegalStateException(s"MOJOModelTemplate, $entityName:\n${problems.mkString("\n")}")
    }
  }

  /** Enum values are held by name, since the MOJO params store enums as strings. */
  private def stringifyDefault(value: Any): String = value match {
    case null => "null"
    case enumValue: java.lang.Enum[_] => s""""${enumValue.name()}""""
    case array: Array[_] => s"Array(${array.map(stringifyDefault).mkString(", ")})"
    case other => stringify(other)
  }

  /** An output has no default in H2O-3: not available is null, NaN for floating point, and zero or false otherwise. */
  private def outputDefault(output: Parameter): String = output.dataType.getSimpleName match {
    case "boolean" => "false"
    case "byte" | "short" | "int" => "0"
    case "long" => "0L"
    case "float" => "Float.NaN"
    case "double" => "Double.NaN"
    case _ => "null"
  }

  protected def resolveParameterConstructorMethod(dataType: Class[_], defaultValue: Any): String = {
    val rawPrefix = resolveParameterConstructorMethodType(dataType, defaultValue)
    val finalPrefix = if (defaultValue == null || dataType.isEnum) s"nullable${rawPrefix.capitalize}" else rawPrefix
    finalPrefix + "Param"
  }

  protected def generateMetricsOverrides(metricsClass: Option[String]): String = metricsClass match {
    case None => ""
    case Some(metrics) =>
      s"""  override def getTrainingMetricsObject(): $metrics = {
         |    val value = super.getTrainingMetricsObject()
         |    if (value == null) null else value.asInstanceOf[$metrics]
         |  }
         |
         |  override def getValidationMetricsObject(): $metrics = {
         |    val value = super.getValidationMetricsObject()
         |    if (value == null) null else value.asInstanceOf[$metrics]
         |  }
         |
         |  override def getCrossValidationMetricsObject(): $metrics = {
         |    val value = super.getCrossValidationMetricsObject()
         |    if (value == null) null else value.asInstanceOf[$metrics]
         |  }""".stripMargin
  }
}
