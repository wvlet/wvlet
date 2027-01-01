package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.transform.RewriteExpr
import wvlet.uni.test.UniTest

/**
  * Prints each query of a spec folder, and checks that the printed text reads as the same query.
  * SQL is also converted to Wvlet. ParserFuzzTest checks all folders, but runs only on the JVM
  *
  * @param ignoredSpec
  *   files that the parser can't read yet, with the reason
  * @param dbTypes
  *   the target of SQL files that DuckDB has no form of
  * @param noWvletForm
  *   SQL files with statements that Wvlet has no syntax for
  */
abstract class RoundTripSpec(
    path: String,
    ignoredSpec: Map[String, String] = Map.empty,
    dbTypes: Map[String, DBType] = Map.empty,
    noWvletForm: Set[String] = Set.empty
) extends UniTest:

  private def check(
      result: PrintedSql.Result,
      expected: PrintedSql.Result = PrintedSql.Fine
  ): Unit =
    result match
      case PrintedSql.Problem(kind, detail) =>
        fail(s"${kind}\nin the printed text:\n${detail}")
      case other =>
        other shouldBe expected

  for unit <- CompilationUnit.fromPath(path) do
    test(s"Roundtrip ${unit.relativeFilePath.replaceAll("/", ":")}") {
      ignoredSpec.get(unit.fileName).foreach(reason => ignore(reason))

      if unit.isSQL then
        // PrintedSql prints for DuckDB, and passes a query that other databases refuse
        val plan   = RewriteExpr.rewriteOnly(ParserPhase.parseOnly(unit), sql = true)
        val dbType = dbTypes.getOrElse(unit.fileName, DBType.DuckDB)
        val text   = SqlGenerator(CodeFormatterConfig(sqlDBType = dbType)).print(plan)
        ParserPhase.parseOnly(CompilationUnit.fromSqlString(text))
        check(
          PrintedSql.problemOf(unit.sourceFile.getContentAsString),
          expected =
            if dbType == DBType.DuckDB then
              PrintedSql.Fine
            else
              PrintedSql.NotPrinted
        )
        check(
          PrintedWvlet.problemOf(unit),
          expected =
            if noWvletForm.contains(unit.fileName) then
              PrintedSql.NotParsed
            else
              PrintedSql.Fine
        )
      else
        check(PrintedWvlet.problemOf(unit, isStrict = true))
    }

end RoundTripSpec

class RoundTripSpecBasic extends RoundTripSpec("spec/basic")
class RoundTripSpecTPCH  extends RoundTripSpec("spec/tpch")
class RoundTripSpecTPCDS extends RoundTripSpec("spec/tpcds")

class RoundTripSpecSqlBasic
    extends RoundTripSpec(
      "spec/sql/basic",
      ignoredSpec = Map("tablesample-unsupported.sql" -> "Sampling forms that are not parsed yet"),
      // DuckDB has no ABSENT ON NULL
      dbTypes = Map("json-object-trino.sql" -> DBType.Trino),
      noWvletForm = Set(
        "array-agg-order-by.sql",
        "filter_clause.sql",
        "grouping-sets-original-issue.sql",
        "grouping-sets-with-data.sql",
        "grouping-sets.sql",
        "json-object-trino.sql",
        "json-object.sql",
        "lag-ignore-nulls-original.sql",
        "tablesample.sql",
        "window-functions-ignore-nulls-duckdb.sql",
        "window-functions-ignore-nulls.sql"
      )
    )

class RoundTripSpecSqlTPCH extends RoundTripSpec("spec/sql/tpc-h")
class RoundTripSpecSqlTPCD extends RoundTripSpec("spec/sql/tpc-ds")
