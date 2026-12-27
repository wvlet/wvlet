package wvlet.lang.compiler.parser

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.transform.RewriteExpr

/**
  * Given a spec file, this test performs the following tests:
  *   - parse a query to generate a LogicalPlan
  *   - print the query using the LogicalPlan
  *   - parse the printed query again
  */
abstract class RoundTripSpec(
    path: String,
    ignoredSpec: Map[String, String] = Map.empty,
    dbTypes: Map[String, DBType] = Map.empty
) extends UniTest:

  for unit <- CompilationUnit.fromPath(path) do
    val specName = unit.relativeFilePath.replaceAll("/", ":")
    test(s"Roundtrip ${specName}") {
      // If the file matches to the ignoredSpec, ignore the test
      ignoredSpec.get(unit.fileName).foreach(reason => ignore(reason))

      val unresolvedPlan = ParserPhase.parseOnly(unit)
      // Run basic expression rewrites
      val rewrittenPlan = RewriteExpr.rewriteOnly(unresolvedPlan)
      debug(rewrittenPlan.pp)

      val config = CodeFormatterConfig(sqlDBType = dbTypes.getOrElse(unit.fileName, DBType.DuckDB))
      val g      =
        if unit.isSQL then
          SqlGenerator(config)
        else
          WvletGenerator(config)
      val str = g.print(rewrittenPlan)
      debug(s"[formatted ${unit.fileName}]\n${str}")

      // Test parsing the generated Wvlet/SQL query
      {
        val reformattedUnit =
          if unit.isSQL then
            CompilationUnit.fromSqlString(str)
          else
            CompilationUnit.fromWvletString(str)
        val newPlan = ParserPhase.parseOnly(reformattedUnit)
        trace(newPlan.pp)
      }
    }

  end for

end RoundTripSpec

class RoundTripSpecBasic extends RoundTripSpec("spec/basic")
class RoundTripSpecTPCH  extends RoundTripSpec("spec/tpch")
class RoundTripSpecTPCDS extends RoundTripSpec("spec/tpcds")
//class WvletRoundTripSpecSqlBasic
//    extends RoundTripSpec(
//      "spec/sql/basic",
//      ignoredSpec = Map(
//        "decimal-literals.sql" -> "Need to decide how to support DECIMAL type in Wvlet",
//        "show-create-view.sql" -> "SHOW CREATE VIEW syntax not yet supported in Wvlet"
//      )
//    )

class RoundTripSpecSqlBasic
    extends RoundTripSpec(
      "spec/sql/basic",
      ignoredSpec = Map("tablesample-unsupported.sql" -> "Sampling forms that are not parsed yet"),
      // DuckDB has no ABSENT ON NULL
      dbTypes = Map("json-object-trino.sql" -> DBType.Trino)
    )

class RoundTripSpecSqlTPCH extends RoundTripSpec("spec/sql/tpc-h")
class RoundTripSpecSqlTPCD extends RoundTripSpec("spec/sql/tpc-ds")
