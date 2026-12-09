---
id: kumaz1
status: open
type: bug
effort: easy
created: 2026-12-07T22:04:13Z
---
# 1.11b Expose preTrained on H2OWord2Vec or drop HasPreTrained

`api-generation` (FeatureEstimatorConfigurations: `word2VecFields = Seq(ExplicitField("pre_trained", "HasPreTrained", null))`)
attaches `HasPreTrained` to a generated `Word2VecParamsV3` trait that no estimator mixes in, so `H2OWord2Vec` has no
`preTrained` param and `setPreTrained` is unreachable. Found by the 1.3 audit (design/persistence-audit.md).
Decide: wire it into `H2OWord2VecParams` (and add it to the `MLFixtures` estimator set in the next fixture set) or
delete the dead trait and config. Word2Vec is not on the Databricks/MOJO critical path; low priority.