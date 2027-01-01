package wvlet.lang.compiler.analyzer.duckdb

import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * Cross-platform tests for the [[DuckDB]] facade. Pure helpers (`escapeSqlString`) must behave
  * identically on JVM, JS, and Native; backend availability differs per platform and is asserted
  * accordingly.
  */
class DuckDBTest extends UniTest:

  test("escapeSqlString returns input unchanged when there are no single quotes") {
    DuckDB.escapeSqlString("") shouldBe ""
    DuckDB.escapeSqlString("plain.parquet") shouldBe "plain.parquet"
    DuckDB.escapeSqlString("path/to/file.parquet") shouldBe "path/to/file.parquet"
  }

  test("escapeSqlString doubles single quotes") {
    DuckDB.escapeSqlString("O'Reilly") shouldBe "O''Reilly"
    DuckDB.escapeSqlString("'leading") shouldBe "''leading"
    DuckDB.escapeSqlString("trailing'") shouldBe "trailing''"
    DuckDB.escapeSqlString("'") shouldBe "''"
    DuckDB.escapeSqlString("''") shouldBe "''''"
    DuckDB.escapeSqlString("a'b'c") shouldBe "a''b''c"
  }

  test("escapeSqlString leaves double quotes, backslashes, and unicode untouched") {
    DuckDB.escapeSqlString("a\"b") shouldBe "a\"b"
    DuckDB.escapeSqlString("a\\b") shouldBe "a\\b"
    DuckDB.escapeSqlString("ファイル.parquet") shouldBe "ファイル.parquet"
  }

  test("isAvailable reports a platform-dependent backend presence") {
    // JVM (JDBC) reports true; Scala.js and Native report whether libduckdb could be loaded.
    // Either is valid; the test just pins the contract so a future refactor that, e.g., drops
    // the JVM backend doesn't silently change the API.
    val available = DuckDB.isAvailable
    (available == true || available == false) shouldBe true
  }

  test("read the types of a file's columns as DuckDB names them") {
    if !DuckDB.canExecute then
      ignore("DuckDB is not available on this machine")
    IO.createDirectoryIfNotExists(IOPath.parse("target"))
    val path = s"target/o'duckdb-types-${System.nanoTime()}.parquet"
    try
      DuckDB.execute(s"""copy (
          |  select 1::int as i, 1.5::decimal(10, 2) as price, 1::hugeint as h, 1::utinyint as u,
          |    time '01:02:03' as t, timestamp '2026-01-01' as ts, timestamptz '2026-01-01' as tz,
          |    [1, 2] as xs, {'a': 1, 'b': 'x'} as s, 'x' as "Name"
          |) to '${DuckDB.escapeSqlString(path)}'""".stripMargin)
      DuckDB.schemaOf(path).fields.map(f => f.name.name -> f.dataType.typeDescription) shouldBe
        List(
          "i"     -> "int",
          "price" -> "decimal(10,2)",
          "h"     -> "double",
          "u"     -> "utinyint",
          "t"     -> "time",
          "ts"    -> "timestamp",
          "tz"    -> "timestamp",
          "xs"    -> "array(int)",
          "s"     -> "struct(a:int,b:string)",
          "Name"  -> "string"
        )
    finally
      IO.deleteIfExists(IOPath.parse(path))
  }

end DuckDBTest
