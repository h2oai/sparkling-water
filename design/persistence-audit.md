# Persistence audit: Spark ML params (Scala 2.12 → 2.13)

Step 1.3 of `RENOVATION_PLAN.md`. Every Sparkling Water stage saves its params with Spark's `DefaultParamsWriter`
(`metadata/part-00000`, each value written by its param's `jsonEncode`); MOJO models add `mojo_model` and
`cross_validation_models/<i>`. No param has a side file. The question for Scala 2.13 is which `jsonEncode`s write
bytes that depend on Scala library classes.

Frozen fixtures that pin today's encodings:
- `ml/src/test/resources/sw_ml_scala_2.12_3.46/` (`MLFixtures`, `CrossVersionPipelineLoadTestSuite`): estimator
  pipelines in which every collection-typed `Param` class holds a non-default value in at least one estimator (the
  suite scans the classpath for estimators and fails when a param class has no such fixture), and
  pipeline models trained by Sparkling Water (the load suite also checks their cross-validation model count).
- `scoring/src/test/resources/sw_scoring_scala_2.12_3.46/` (`ScoringFixtures`, `CrossVersionMOJO*LoadTestSuite`).

## Needs JSON (step 1.11)

Params written with H2O `AutoBuffer.putASer`: each element is Java-serialised (`ObjectOutputStream`) and the buffer is
stored as a JSON array of byte values. `getASer` reads with a plain `ObjectInputStream`, so a class whose
`serialVersionUID` differs between the writing and the reading build fails with `InvalidClassException`.

| Owner | Param | Value type | Param class | Scala classes in the bytes | Risk |
|---|---|---|---|---|---|
| `H2OGLM`, `H2OCoxPH` (`HasInteractionPairs`); nested in `H2OGridSearch.algo` and `H2OStackedEnsemble.baseAlgorithms` | `interactionPairs` | `Array[(String, String)]` | `NullableStringPairArrayParam` (`ml`) | `scala.Tuple2`: `serialVersionUID` 3356420310891166197 in 2.12.18, 142951686315914362 in 2.13.6 | Unreadable on 2.13 when set. Only a raw `set`/`_set` stores a value: `setInteractionPairs` is a no-op and the default `null` is written as JSON `null`. Fixtures: `estimators/glm`, `estimators/stacked_ensemble`. |
| `H2OGridSearch` | `hyperParameters` | `java.util.Map[String, Array[AnyRef]]` | `HyperParamsParam` | None for the values the API documents (`java.lang.Integer`/`Double`/`String`/`Boolean`, `int[]`, `java.util.ArrayList` from Python); any Scala value a caller puts in the array (`Seq`, `Option`, `Tuple2`, `BigDecimal`) is serialised as is | Readable on 2.13 for documented values; tied to the `AutoBuffer` format. Fixtures: `estimators/grid_search_gbm` (`Integer`, `Double`, `String`), `estimators/grid_search_deep_learning` (`int[]`). |
| none today | — | `Array[(String, String)]` | `NullableStringPairArrayParam` (`scoring`, a split-package copy of the `ml` class) | `scala.Tuple2` | Latent: `api-generation` maps H2O `StringPairV3[]` fields to it (`ParametersTemplateBase`). |

## Legacy read only

| Owner | Params | Value type | Encoding | Risk |
|---|---|---|---|---|
| `H2OMOJOModel` and subclasses, metric objects, estimators with DataFrame params | `modelSummary`, `scoringHistory`, `featureImportances`, `crossValidationMetricsSummary`, `coefficients`, algorithm tables, metric tables, `betaConstraints`, `userX`, … | `DataFrame` | `NullableDataFrameParam`: JSON (`JSONDataFrameSerializer`) since 3.36.0.1. Older saves hold a base64 Java-serialised `StructType` + `java.util.List[Row]`, read by `DataFrameJsonSerialization` through `CompatibilityObjectInputStream`, which tolerates `serialVersionUID` changes. | The old bytes contain `scala.collection.immutable.Map$EmptyMap$` (via `Metadata`) and Spark classes; a Spark class change already broke them on Spark 3.4 (`H2OMOJOModelTestSuite`, fixtures `sw_mojo_scala_2.1x_df_java_serde`). Affects models saved before 3.36.0.1 only. |

## Not at risk

- JSON: `AlgoParam`, `NullableAlgoArrayParam` (nested params use their own encoders), `DictionaryParam`,
  `NullableDictionaryParam`, `MapStringDoubleParam`, `NullableMapStringDoubleParam`, `MapStringStringParam`,
  `NullableMetricsParam`, `NullableVectorArrayParam`, `NullableMatrixArrayParam`, primitive and array params,
  `NullableDataFrameArrayParam`.
- Always `null`: `NonSerializableNullableDataFrameParam` (`validationDataFrame`, `blendingDataFrame`).
- H2O binary without Java serialisation: `NullableStringArrayArrayParam` (`AutoBuffer.putAAStr`) for
  `interactionConstraints`, GAM `gamCols`, target encoder `inputCols`.
- Every other generic param is a `Param[String]`; no enum or case-class values are stored.

## Other findings

- `NullableMatrixArrayParam.jsonEncode` writes `numRows` as `numCols`, so a non-square `initialWeights` matrix cannot
  be loaded (the fixture uses square matrices).
- `H2OWord2Vec` does not expose `preTrained`: `api-generation` puts `HasPreTrained` on a generated `Word2VecParamsV3`
  trait that no estimator mixes in.
- DataFrame params come back with every field nullable: `JSONDataFrameSerializer` stores the exact schema, but reads the
  rows through `spark.read.schema(...).json`, which relaxes nullability. Values are unaffected.
- Every model trained by Sparkling Water stores H2O's reproducibility information (node address, JVM arguments, cluster
  name) in `modelDetails` and in the MOJO; the fixture generator pins neutral values for these, refuses to run with
  `JAVA_TOOL_OPTIONS`/`_JAVA_OPTIONS`/`JDK_JAVA_OPTIONS` set, and fails if the written fixtures (MOJO zip entries
  included) contain the home directory, user name, host name or a non-loopback address of the generating machine.
