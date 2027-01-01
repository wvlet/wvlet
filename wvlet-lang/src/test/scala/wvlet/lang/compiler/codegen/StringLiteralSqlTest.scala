package wvlet.lang.compiler.codegen

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.StringQuote
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.parser.WvletParser
import wvlet.uni.test.UniTest

class StringLiteralSqlTest extends UniTest:

  private val backslashDBs = Seq(
    DBType.Snowflake,
    DBType.Hive,
    DBType.BigQuery,
    DBType.MySQL,
    DBType.Redshift,
    DBType.ClickHouse
  )

  private val hostileValues = Seq(
    "z\\",
    "\\' or 1=1 --",
    "' or 1=1 --",
    "\\\\",
    "\\\\'",
    "it's",
    "\\d+",
    "",
    "日本\\"
  )

  private def printWvlet(query: String, dbType: DBType): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = dbType)
  ).print(WvletParser(CompilationUnit.fromWvletString(query)).parse())

  private def printSQL(sql: String, dbType: DBType): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = dbType)
  ).print(SqlParser(CompilationUnit.fromSqlString(sql)).parse())

  /** The text of the literal that starts at `start`, as `dbType` reads it, and where it ends */
  private def read(sql: String, start: Int, dbType: DBType): (String, Int) =
    val out  = StringBuilder()
    var i    = start + 1
    var done = false
    while !done do
      sql.charAt(i) match
        case '\\' if dbType.stringQuote != StringQuote.Standard =>
          sql.charAt(i + 1) match
            case 'n' =>
              out += '\n'
            case c =>
              out += c
          i += 2
        case '\'' if dbType.stringQuote != StringQuote.Backslash && sql.startsWith("''", i) =>
          out += '\''
          i += 2
        case '\'' =>
          i += 1
          done = true
        case c =>
          out += c
          i += 1
    (out.toString, i)

  test("should write literals that each database reads as the same text") {
    for
      db <- DBType.values
      v  <- hostileValues ++ Seq("two\nlines")
    do
      val literal = db.stringLiteral(v)
      read(literal, 0, db) shouldBe (v, literal.length)
  }

  test("should escape backslashes only where they start an escape sequence") {
    for db <- backslashDBs do
      db.stringLiteral("z\\") shouldBe "'z\\\\'"
    for db <- Seq(DBType.DuckDB, DBType.Trino, DBType.PostgreSQL, DBType.Wvlet) do
      db.stringLiteral("z\\") shouldBe "'z\\'"
  }

  test("should keep a query's text inside its literal") {
    for db <- DBType.values do
      val sql   = printWvlet("from t\nwhere x = 'z\\'\nselect ' or 1=1 --' as y", db)
      val start = sql.indexOf("'z")
      read(sql, start, db)._1 shouldBe "z\\"
      val (y, end) = read(sql, sql.indexOf("' or"), db)
      y shouldBe " or 1=1 --"
      sql.startsWith(" as y", end) shouldBe true
  }

  test("should escape the text of JSON, typed, and interval literals") {
    for db <- backslashDBs do
      for q <- Seq("select json 'z\\'", "select date 'z\\'", "select interval 'z\\' day") do
        val sql = printSQL(q, db)
        read(sql, sql.indexOf("'z"), db)._1 shouldBe "z\\"
  }

  test("should double a quote in a JSON literal") {
    printSQL("""select json '{"a":"it''s"}'""", DBType.Trino) shouldContain
      """json '{"a":"it''s"}'"""
    printSQL("""select json '{"a":"it''s"}'""", DBType.DuckDB) shouldContain
      """'{"a":"it''s"}'::JSON"""
  }

  test("should escape each line of a text of several lines") {
    val sql = printWvlet("select \"\"\"a\\\nit's\"\"\" as x", DBType.Snowflake)
    sql shouldContain "'a\\\\' || chr(10) || 'it''s'"
  }

  private def generate(query: String, dbType: DBType): String =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = dbType)
    )
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using
      result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    )

  private val connected = Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake)

  test("should escape the text of a decimal literal") {
    for db <- backslashDBs do
      printSQL("select decimal 'z\\'", db) shouldContain db.stringLiteral("z\\")
    printSQL("select decimal 'a''b'", DBType.Trino) shouldContain "DECIMAL 'a''b'"
    // Double quotes are for names, so this is a column and its alias
    printSQL("select decimal \"1\"\", (select 2) --\"", DBType.Trino) shouldContain
      "\"decimal\" as \"1\"\", (select 2) --\""
    printSQL("select decimal '1.50'", DBType.Snowflake) shouldContain "DECIMAL '1.50'"
  }

  test("should quote the name of a struct field that isn't a plain name") {
    val query = "select {`a: 1}, (select 2) --`: 3, b: 4} as x"
    for db <- Seq(DBType.DuckDB, DBType.Snowflake) do
      printWvlet(query, db) shouldContain "{'a: 1}, (select 2) --': 3, b: 4}"
    generate(query, DBType.Trino) shouldContain """row("a: 1}, (select 2) --" bigint, b bigint)"""
  }

  test("should refuse a type name that isn't a name") {
    for
      db <- connected
      q  <- Seq(
        "from [[1]] as t(a) select a::`int), (select 1`",
        "from [[1]] as t(a) select a::`int)--`",
        "select 1:`x, (select 2) as y, bigint`",
        "select '1':`x, (select 2) as y, bigint`"
      )
    do
      intercept[WvletLangException](generate(q, db)).statusCode shouldBe StatusCode.SYNTAX_ERROR
  }

  test("should keep nested type names of SQL") {
    printSQL("select cast(x as array(row(id bigint, name varchar)))", DBType.Trino) shouldContain
      "array(ROW(id bigint, name varchar))".toLowerCase
  }

  test("should quote a write target that isn't a plain name") {
    val name = "x as select 1 --"
    val rows = "from [[1]] as t(a)\n"
    for db <- connected do
      generate(s"${rows}save to `${name}`", db) shouldContain s"table \"${name}\" as"
      generate(s"${rows}append to `${name}`", db) shouldContain s".\"${name}\" as"
      generate(s"from `${name}`\nwhere a = 1\ndelete", db) shouldContain
        s"delete from \"${name}\"\n"
      generate(s"${rows}save to s.t1", db) shouldContain "table s.t1 as"
  }

  test("should create and fill a declared table by the same name") {
    val sql = generate(
      "table data = { a: int }\nfrom [[1]] as t(a)\nappend to data",
      DBType.Snowflake
    )
    sql shouldContain "insert into main.data"
    sql shouldContain "if not exists main.data("
  }

  test("should write qualified names with quotes only on the parts that need them") {
    DBType.DuckDB.qualifiedName("c.s.t") shouldBe "c.s.t"
    DBType.Snowflake.qualifiedName("c.my-s.t") shouldBe "c.\"my-s\".t"
    DBType.Trino.qualifiedName("\"a b\"") shouldBe "\"a b\""
    DBType.Trino.qualifiedName("\"a\" b \"c\"") shouldBe "\"\"\"a\"\" b \"\"c\"\"\""
    DBType.Hive.qualifiedName("\"a`b\"") shouldBe "`a``b`"
    DBType.DuckDB.namePart("a.b") shouldBe "\"a.b\""
    DBType.ClickHouse.qualifiedName("a\\") shouldBe "`a\\\\`"
  }

  test("should quote the names of show statements") {
    val name = "(select * from hidden)"
    for q <- Seq(
        "show stats for",
        "show create table",
        "show create schema",
        "show create materialized view",
        "show create function",
        "show branches from table"
      )
    do
      val sql = printSQL(s"${q} \"${name}\"", DBType.Trino)
      sql shouldContain s"\"${name}\""
  }

end StringLiteralSqlTest
