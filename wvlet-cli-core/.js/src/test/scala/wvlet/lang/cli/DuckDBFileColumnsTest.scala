package wvlet.lang.cli

import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import scala.scalajs.js

/**
  * The npm CLI is an ES module, which has no `require`. Tests see one: those of wvlet-lang link as
  * CommonJS, and here Node.js defines a global one for the test runner's script
  */
class DuckDBFileColumnsTest extends UniTest:

  test("should read the columns of a CSV file with DuckDB in an ES module") {
    if !DuckDB.isAvailable then
      ignore("libduckdb is not available on this machine")
    val file = IOPath.parse(s"target/duckdb-file-columns-${System.nanoTime()}.csv")
    FileSystem.writeString(file, "a,b\n1,x\n")
    val global  = js.Dynamic.global.globalThis
    val require = global.require
    global.require = js.undefined
    try
      DuckDB.schemaOf(file.path).fields.map(_.name.name) shouldBe List("a", "b")
      // Callers handle folders
      DuckDB.schemaOf("target").fields shouldBe Nil
    finally
      global.require = require
      FileSystem.delete(file)
  }

end DuckDBFileColumnsTest
