/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.runner

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.hive.HiveConnectorFactory
import wvlet.uni.test.TestTag

/**
  * Runs the specs of spec/basic on a real Hive, in a schema of its own. The specs that can't run
  * there are listed with the reason, and one that starts to pass has to leave the list.
  *
  * concat-values.wv expects the rows of a union in the order of its inputs, which Hive keeps only
  * at times
  */
class HiveBasicSpec extends ConnectorSpecRunner("spec/basic", _ != "concat-values.wv"):
  if HiveTestEnv.address.isEmpty then
    skip(HiveTestEnv.missingMessage)

  // Wvlet keeps the tables of a schema in a file for some minutes, also those of the last run
  private val schema = s"wv_basic_spec_${System.currentTimeMillis()}"

  override protected def tags: Seq[TestTag] = Seq(TestTag.Integration)

  override protected def unsupported: Map[String, String] = Map(
    "Has no Hive version of a function, or one that differs" ->
      Seq(
        "agg_row_methods",
        "def-return-cast",
        "engine-native-func",
        "function-arg-comparison",
        "json-pointer",
        "stdlib_array",
        "stdlib_binary",
        "stdlib_ids",
        "stdlib_map",
        "stdlib_map_agg",
        "stdlib_range",
        "stdlib_to_array_ordered",
        "stdlib_units",
        "stdlib_vector",
        "ulid",
        "val-once"
      ),
    "Hive has no lambdas" ->
      Seq(
        "lambda",
        "lambda-chain",
        "lambda-names-in-defs",
        "stdlib_array_lambda",
        "struct-field-methods"
      ),
    "Hive has no unnest or range in FROM" ->
      Seq("for-loop", "range-table-function", "unnest", "unnest-select-star"),
    "Hive finds the key of `join using` ambiguous" ->
      Seq("exclude-shared-names", "join-using", "values"),
    "Hive has no pivot, unpivot, or as-of join" ->
      Seq(
        "columns_named_true",
        "join-asof",
        "pivot-columns",
        "pivot-naming",
        "table_val_asof_join",
        "with-values",
        "unpivot"
      ),
    "Hive has no recursion for graphs" ->
      Seq("connected-components", "reachable", "type-class-mappings"),
    "Hive has no rendezvous sampling"             -> Seq("sample-rendezvous"),
    "Hive has no reservoir sampling"              -> Seq("names-after-limit", "sample-join"),
    "Hive has no `* exclude`"                     -> Seq("operators-over-raw-sql"),
    "Hive can't return the rows of a group"       -> Seq("group-by-rows", "sql-block-folding"),
    "Hive takes one column in the subquery of IN" ->
      Seq("methods-in-subqueries", "tuple-in-subquery", "tuple-not-in-subquery"),
    "Hive reads no field by obj['name']" -> Seq("struct"),
    "Hive has no `* replace`"            -> Seq("add-replaces-column"),
    "Hive has no information_schema"     ->
      Seq("catalog/information_schema", "show-catalogs", "show-schemas", "show-tables"),
    "Needs a transactional table" ->
      Seq(
        "append-by-name",
        "ddl/update-and-upsert",
        "ddl/write-quoted-columns",
        "update/delete",
        "update/filters-of-writes"
      ),
    "Hive has other forms of constraints and ALTER TABLE" ->
      Seq("ddl/reshape", "ddl/reshape-constraints", "ddl/table-constraints", "ddl/table-defaults"),
    "Hive names no result column after its expression, and renames one of two with the same name" ->
      Seq("self-join-same-name", "string-concat"),
    "Hive reads -0.0 as 0.0"                 -> Seq("test-exact"),
    "Flow tables have names that Hive hides" -> Seq("flow-params", "flow-run"),
    "Reads or writes local files, or names a database of the other specs" ->
      Seq(
        "ddl/attach-database",
        "debug-save",
        "model/model1",
        "nested-json",
        "query",
        "update/append-to-file",
        "with-cte"
      ),
    "Runs on the Wvlet engine, but this test compiles it for Hive" -> Seq("agg_col_type"),
    "SQL of DuckDB or in double quotes"                            ->
      Seq(
        "duckdb/array_value",
        "duckdb/execute",
        "duckdb/from_table_function",
        "duckdb/map_value",
        "duckdb/use-connector",
        "string-interpolation",
        "triple-quote",
        "update/save-with-options"
      )
  ).flatMap((reason, specs) => specs.map(s => s"${s}.wv" -> reason))

  private var statements = 0

  override protected val monitor: QueryProgressMonitor =
    new QueryProgressMonitor:
      override def newQuery(sql: String): Unit               = statements += 1
      override def reportProgress(metric: QueryMetric): Unit = {}

  // A spec that only reads local files runs on the Wvlet engine, and says nothing about Hive
  override protected def handleResult(result: QueryResult): Unit =
    val sent = statements
    statements = 0
    super.handleResult(result)
    if sent == 0 then
      skip("Sends no statement to Hive")

  // On a connection of its own, as the one of the specs starts in the schema
  private def withHive(sql: String): Unit =
    val hive = HiveConnectorFactory.create(HiveTestEnv.connectorConfig, workEnv)
    try hive.engine.foreach(_.execute(sql)(using QueryProgressMonitor.noOp))
    finally hive.close()

  withHive(s"create schema ${schema}")

  runSpecs(
    Profile(
      name = "hive",
      connectors = Seq(HiveTestEnv.connectorConfig.copy(schema = Some(schema)))
    ),
    catalog = "hive",
    schema = schema,
    () => withHive(s"drop schema if exists ${schema} cascade")
  )

end HiveBasicSpec
