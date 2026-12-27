package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.StringQuote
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

end StringLiteralSqlTest
