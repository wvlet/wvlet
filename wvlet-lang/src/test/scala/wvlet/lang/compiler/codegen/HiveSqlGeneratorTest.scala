package wvlet.lang.compiler.codegen

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.parser.WvletParser

class HiveSqlGeneratorTest extends UniTest:

  private def generateSQL(wvlet: String): String =
    val unit      = CompilationUnit.fromWvletString(wvlet)
    val plan      = WvletParser(unit).parse()
    val generator = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.Hive))
    generator.print(plan)

  private def printSQL(sql: String, dbType: DBType = DBType.Hive): String =
    val plan = SqlParser(CompilationUnit.fromSqlString(sql)).parse()
    SqlGenerator(CodeFormatterConfig(sqlDBType = dbType)).print(plan).replaceAll("\\s+", " ")

  test("should print set operands that need grouping as derived tables") {
    val q = "select a from t except (select b from u union all select c from v)"
    printSQL(q) shouldContain
      "except select * from (select b from u union all select c from v) as t"
    printSQL("(select a from t limit 1) union all select b from u") shouldContain
      "select * from (select a from t limit 1) as t union all"
    // Other engines read operands in parentheses
    printSQL(q, DBType.Trino) shouldContain "except (select b from u union all select c from v)"
  }

  test("should print a WITH operand as a derived table for every engine") {
    for t <- Seq(DBType.Trino, DBType.DuckDB, DBType.Snowflake) do
      printSQL(
        "select 2 as x union all (with a as (select 1 as x) select x from a)",
        t
      ) shouldContain "union all select * from (with a as"
      printSQL(
        "(with a as (select 1 as x) select x from a order by x limit 1) union all select 2",
        t
      ) shouldContain "select * from (with a as"
  }

  test("should print nested set operations for Hive without operands in parentheses") {
    printSQL("select * from (select a from t union all select b from u) x") shouldContain
      "( select a from t union all select b from u )"
    printSQL(
      "select * from (select a from t except (select b from u union all select c from v)) x"
    ) shouldContain
      "select a from t except select * from (select b from u union all select c from v) as t )"
  }

  test("should print the operands of concat for Hive without parentheses") {
    generateSQL("from a concat { from b limit 1 }").replaceAll("\\s+", " ") shouldContain
      "union all select * from (select * from b limit 1) as t"
    generateSQL("from a concat { from b }").replaceAll("\\s+", " ") shouldContain
      "union all select * from b"
  }

  test("should print a chain of set operations without derived tables") {
    printSQL("select a from t union all select b from u union all select c from v") shouldBe
      "select a from t union all select b from u union all select c from v"
  }

  test("array constructor syntax") {
    val sql = generateSQL("select [1, 2, 3] as arr")
    // Hive uses ARRAY prefix syntax
    sql shouldContain "ARRAY[1, 2, 3]"
  }

  test("struct syntax for Hive") {
    // In Hive, struct literals should use named_struct
    val sql = generateSQL("select {a: 1, b: 2} as s")
    debug(s"Generated SQL: $sql")
    // For now, Wvlet outputs struct syntax as-is
    // TODO: Transform to named_struct('a', 1, 'b', 2) for Hive
    sql shouldContain "{a: 1, b: 2}"
  }

  test("VALUES without parentheses") {
    val unit = CompilationUnit.fromSqlString("insert into t values (1, 'a'), (2, 'b')")
    val plan = SqlParser(unit).parse()
    val sql  = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.Hive)).print(plan)
    debug(s"Generated SQL: $sql")
    // Hive doesn't require parentheses around VALUES
    sql shouldContain "values"
    sql shouldNotContain "(values"
  }

  test("should name the columns of a table value with Hive's table function") {
    printSQL("select * from (values (1, 10)) as t(id, x)") shouldContain
      "from table(values (1, 10)) as t(id, x)"
    printSQL("select * from (values (1, 10)) as t") shouldContain "from (values (1, 10)) as t"
    printSQL("select * from (values (1, 10))") shouldContain "from (values (1, 10)) as wv_values"
    printSQL("select * from (values (1)) cross join (values (2))") shouldContain
      "(values (2)) as wv_values2"
    printSQL("select * from (values 1, 2) as t(id)") shouldContain
      "from table(values (1), (2)) as t(id)"
    generateSQL("from [[1, 10]] as t(id, x)").replaceAll("\\s+", " ") shouldContain
      "from table(values (1, 10)) as t(id, x)"
    printSQL("select * from (values (1, 10)) as t(id, x)", DBType.DuckDB) shouldContain
      "from (values (1, 10)) as t(id, x)"
  }

  test("should quote identifiers with backquotes for Hive") {
    printSQL("select a as \"order count\" from t") shouldBe "select a as `order count` from t"
    printSQL("select \"a`b\" from \"my table\" as \"x y\"") shouldBe
      "select `a``b` from `my table` as `x y`"
    printSQL("select a as \"order count\" from t", DBType.Trino) shouldBe
      "select a as \"order count\" from t"
    generateSQL("from t select a as `order count`") shouldContain "as `order count`"
    printSQL(
      "select * from (select 1 as \"a b\") as t natural join (select 1 as \"a b\") as u"
    ) shouldContain "using (`a b`)"
  }

  test("should quote identifiers with backquotes and escapes for BigQuery") {
    printSQL("select a as \"order count\", \"order\" from t", DBType.BigQuery) shouldBe
      "select a as `order count`, `order` from t"
    printSQL("select \"a`b\", \"c\\d\" from t", DBType.BigQuery) shouldBe
      "select `a\\`b`, `c\\\\d` from t"
  }

  test("should quote the catalog column of show schemas in the dialect's quote") {
    def showSchemas(dbType: DBType): String =
      val unit   = CompilationUnit.fromWvletString("show schemas")
      val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
        .compileSingleUnit(unit)
      GenSQL.generateSQL(unit)(using result.context)
    for t <- Seq(DBType.Hive, DBType.BigQuery) do
      showSchemas(t) shouldContain "catalog_name as `catalog`"
    showSchemas(DBType.Trino) shouldContain "catalog_name as \"catalog\""
  }

  test("should print an aliased subquery in one pair of parentheses") {
    for t <- Seq(DBType.Hive, DBType.Trino, DBType.DuckDB, DBType.Snowflake) do
      printSQL("select x from (select a as x from t) as s", t) shouldNotContain "( ("
      printSQL("select x from (select a from t union all select b from u) as s", t) shouldNotContain
        "( ("
      printSQL("select * from (values (1, 2)) as t(a, b)", t) shouldContain "(values (1, 2"
      printSQL("select * from (select * from (values (1, 2)) as t(a, b)) as s", t).replace(
        "( ",
        "("
      ) shouldNotContain "((select"
    printSQL("select * from (values (1)) as t(\"a b\")") shouldContain "as t(`a b`)"
  }

  test("should print a decimal with its leading zero") {
    printSQL("select a from t where a > .06") shouldContain "a > 0.06"
  }

end HiveSqlGeneratorTest
