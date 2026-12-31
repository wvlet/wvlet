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

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.EngineCatalog
import wvlet.lang.model.DataType
import wvlet.lang.model.plan.FileRef
import wvlet.lang.model.plan.FileScan
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.io.IO
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * The in-process engine types the Parquet and CSV files that a query reads, so that methods on
  * their columns resolve. On Node.js and Native without libduckdb, and for folders, globs, and
  * Iceberg tables everywhere, nothing else does. Checks values: a column typed `any` may give NULL
  * without an error.
  */
class EngineFileSchemaTest extends UniTest:
  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  private def newFolder(): String =
    val dir =
      s"target/engine-file-schema/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    IO.createDirectoryIfNotExists(IO.path(dir))
    IO.currentDirectory.resolve(dir).posixPath

  /** Run `statements` in one session that works in `dir` */
  private def run(dir: String, statements: String*): Unit =
    val profile = Profile(
      "test",
      List(
        ConnectorConfig(
          name = "wvlet",
          `type` = "wvlet",
          default = true,
          properties = Map("warehouse" -> "wh")
        )
      )
    )
    val runner = PlanScriptRunner(
      WorkEnv(dir, logLevel = LogLevel.WARN),
      profile,
      interactive = false
    )
    try statements.foreach { q =>
        runner.runStatement(QueryRequest(q)).getAllErrors.headOption.foreach(e => throw e)
      }
    finally runner.close()

  private val save = "from [[16, 'ab']] as t(n, s)\nsave to"

  private def methodsOf(path: String): String =
    s"from '${path}'\nselect n.sqrt as a, s.upper as b\ntest _.rows should be [[4.0, 'AB']]"

  test("resolve methods on a Parquet file's columns") {
    val dir = newFolder()
    run(dir, s"${save} 'x.parquet'", methodsOf("x.parquet"), methodsOf(s"${dir}/x.parquet"))
  }

  test("resolve methods on the columns of a folder and a glob") {
    val dir = newFolder()
    IO.createDirectoryIfNotExists(IO.path(s"${dir}/d"))
    run(dir, s"${save} 'd/x.parquet'", methodsOf("d"), methodsOf(s"${dir}/d/*.parquet"))
  }

  test("resolve methods on the columns of an Iceberg table") {
    val dir = newFolder()
    run(
      dir,
      s"${save} items",
      methodsOf("wh/main/items"),
      methodsOf("wh/main/items/metadata/v1.metadata.json")
    )
  }

  test("see the columns of a rewritten folder") {
    val dir = newFolder()
    IO.createDirectoryIfNotExists(IO.path(s"${dir}/d"))
    run(
      dir,
      s"${save} 'd/x.parquet'",
      methodsOf("d"),
      "from [['cd']] as t(n)\nsave to 'd/x.parquet'",
      "from 'd'\nselect n.upper as a\ntest _.rows should be [['CD']]"
    )
  }

  test("resolve methods on the columns of CSV and TSV files") {
    val dir = newFolder()
    IO.writeString(IO.path(s"${dir}/c.csv"), "n,s\n16,ab\n")
    IO.writeString(IO.path(s"${dir}/t.tsv"), "n\ts\n16\tab\n")
    run(dir, methodsOf("c.csv"), methodsOf(s"${dir}/c.csv"), methodsOf("t.tsv"))
  }

  test("add numbers to a column of codes with leading zeros, which DuckDB reads as text") {
    val dir = newFolder()
    IO.writeString(IO.path(s"${dir}/c.csv"), "zip,t,d\n007,a,x\n010,b,\n\"\",c,\n")
    run(
      dir,
      "from 'c.csv' select zip + 1 as n\ntest _.rows should be [[8], [11], [null]]",
      "from 'c.csv' select zip::string as z, zip * 2 as n\ntest _.rows should be [['007', 14], ['010', 20], [null, null]]"
    )
  }

  test("keep the dates of a CSV file that DuckDB types") {
    if !DuckDB.canExecute then
      skip("libduckdb is not installed")
    val dir = newFolder()
    IO.writeString(IO.path(s"${dir}/d.csv"), "zip,d\n007,2024-03-05\n")
    run(dir, "from 'd.csv' select d.year as y, zip + 1 as n\ntest _.rows should be [[2024, 8]]")
  }

  test("type CSV files from the engine") {
    val dir = newFolder()
    IO.writeString(IO.path(s"${dir}/c.csv"), "n,s,d,b,m\n16,ab,1.5,true,1\n,,,,false\n")
    val engine = WvletEngine(baseDir = dir)
    engine
      .fileSchema("c.csv")
      .get
      .fields
      .map(f => f.name.name -> f.dataType.typeDescription) shouldBe
      List("n" -> "long", "s" -> "string", "d" -> "double", "b" -> "boolean", "m" -> "any")
    // A rewrite within the resolution of the modified time
    IO.writeString(IO.path(s"${dir}/c.csv"), "n,s,d,b,m\nxx,ab,1.5,true,1\n,,,,false\n")
    engine.fileSchema("c.csv").get.fields.head.dataType.typeDescription shouldBe "string"
  }

  test("report a missing file when the query runs") {
    val e = intercept[WvletLangException] {
      run(newFolder(), "from 'missing.parquet'\nselect n.sqrt as a")
    }
    // Node.js reports it with another status code
    e.getMessage shouldContain "missing.parquet"
  }

  private def compiler(dir: String): Compiler = Compiler(
    CompilerOptions(sourceFolders = List(dir), workEnv = WorkEnv(dir), dbType = DBType.Wvlet)
  )

  test("ask the engine for a Parquet file's columns, not DuckDB") {
    val dir = newFolder()
    run(dir, s"${save} 'x.parquet'")
    val engine = WvletEngine(baseDir = dir)
    var asked  = 0
    val c      = compiler(dir)
    c.setDefaultCatalog(
      EngineCatalog.compileCatalog(
        "wvlet",
        fileSchema =
          p =>
            asked += 1
            engine.fileSchema(p)
      )
    )
    c.compileSingleUnit(CompilationUnit.fromWvletString("from 'x.parquet' select n.sqrt as a"))
      .reportAllErrors
    (asked > 0) shouldBe true
  }

  // The plan's reference to its file: a FileScan when typed
  private def fileInput(c: Compiler, path: String) =
    val unit = CompilationUnit.fromWvletString(s"from '${path}'")
    c.compileSingleUnit(unit).reportAllErrors
    var typed   = false
    var untyped = false
    unit
      .resolvedPlan
      .traverse {
        case f: FileScan =>
          typed = f.relationType.isResolved && f.relationType.fields.nonEmpty
        case f: FileRef =>
          untyped = true
      }
    (typed, untyped)

  test("type files for a compiler without a session, and not without the engine") {
    val dir = newFolder()
    IO.createDirectoryIfNotExists(IO.path(s"${dir}/d"))
    run(dir, s"${save} 'd/x.parquet'")
    val c = compiler(dir)
    fileInput(c, "d") shouldBe (false, true)
    WvletEngineSession.typeFilesWithEngine(c, dir)
    fileInput(c, "d") shouldBe (true, false)
    // A switch to another catalog takes the engine's answer away
    c.setDefaultCatalog(compiler(dir).getDefaultCatalog)
    fileInput(c, "d") shouldBe (false, true)
  }

  test("type a Parquet column of bytes as text for a compiler when the engine reads it so") {
    val dir = newFolder()
    run(dir, "from [['ab']] as t(s)\nselect s::binary as b\nsave to 'bin.parquet'")
    def typeOfB(binaryAsString: Boolean): String =
      val c = compiler(dir)
      WvletEngineSession.typeFilesWithEngine(c, dir, binaryAsString)
      c.getDefaultCatalog.findFileSchema("bin.parquet").get.columnTypes.head.dataType.typeName.name
    typeOfB(false) shouldBe "binary"
    typeOfB(true) shouldBe "string"
  }

  test("leave a metadata.json of no Iceberg table to the JSON analyzer") {
    val dir = newFolder()
    IO.writeString(IO.path(s"${dir}/x.metadata.json"), """[{"n": 16}]""")
    val c = compiler(dir)
    fileInput(c, "x.metadata.json") shouldBe (true, false)
    WvletEngineSession.typeFilesWithEngine(c, dir)
    fileInput(c, "x.metadata.json") shouldBe (true, false)
  }

  test("build a model that calls methods on a Parquet file's columns") {
    val dir = newFolder()
    run(dir, s"${save} 'd.parquet'")
    IO.writeString(
      IO.path(s"${dir}/m.wv"),
      """model m with { materialized: 'table' } = {
        |  from 'd.parquet'
        |  select n.sqrt as a, s.upper as b
        |}
        |""".stripMargin
    )
    val workEnv = WorkEnv(dir, logLevel = LogLevel.WARN)
    val profile = Profile(
      "test",
      List(
        ConnectorConfig(
          name = "wvlet",
          `type` = "wvlet",
          default = true,
          properties = Map("warehouse" -> "wh")
        )
      )
    )
    val plan    = ModelBuildPlan.plan(dir, workEnv, Nil, DBType.Wvlet)
    val builder = ModelBuilder(profile, workEnv)
    val result  =
      try builder.build(plan)
      finally builder.close()
    result.isSuccess shouldBe true
    IO.delete(IO.path(s"${dir}/m.wv"))
    run(dir, "from m\ntest _.rows should be [[4.0, 'AB']]")
  }

  test("know no schema of remote paths, other formats, and unreadable files") {
    val dir = newFolder()
    IO.writeString(IO.path(s"${dir}/bad.parquet"), "not a Parquet file")
    IO.writeString(IO.path(s"${dir}/empty.csv"), "")
    IO.writeString(IO.path(s"${dir}/j.json"), """[{"a": 1}]""")
    val engine = WvletEngine(baseDir = dir)
    for p <- Seq(
        "https://localhost:1/x.parquet",
        "s3://bucket/x.parquet",
        "s3://bucket/*.parquet",
        "bad.parquet",
        "missing.parquet",
        "missing.csv",
        "empty.csv",
        "https://localhost:1/x.csv",
        "s3://bucket/x.csv",
        "j.json"
      )
    do
      engine.fileSchema(p) shouldBe None
  }

end EngineFileSchemaTest
