package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.SqlPrinting
import wvlet.uni.test.UniTest

class AttachDatabaseSqlTest extends UniTest with SqlPrinting:

  test("should lower use-as to an attach statement") {
    val sql = printSQL("use 'archive.duckdb' as archive")
    sql shouldContain "attach 'archive.duckdb' as archive"
  }

  test("should attach a DuckDB file with import database and the alias its name gives") {
    printSQL("import database 'data/archive.duckdb'") shouldContain
      "attach 'data/archive.duckdb' as archive"
    printSQL("import database 'x.duckdb' as a with read_only: true") shouldContain
      "attach 'x.duckdb' as a"
  }

  test("should infer the engine type from the uri scheme") {
    val sql = printSQL("use 'postgres://host/db' as pg")
    sql shouldContain "attach 'postgres://host/db' as pg"
    sql shouldContain "TYPE postgres"
  }

  test("should print boolean options as bare flags") {
    val sql = printSQL("use 'x.duckdb' as x with read_only: true")
    sql shouldContain "attach 'x.duckdb' as x"
    sql shouldContain "READ_ONLY"
  }

  test("should let an explicit engine option override scheme inference") {
    val sql = printSQL("use 'postgres://host/db' as pg with engine: 'mysql'")
    sql shouldContain "TYPE mysql"
    sql.contains("TYPE postgres") shouldBe false
  }

end AttachDatabaseSqlTest
