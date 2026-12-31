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
package wvlet.lang.runner.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.runner.PlanExecutor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/** `save to` / `append to` a data file on the wvlet engine, read back by the engine */
class WvletEngineFileWriteTest extends UniTest:
  private val workDir =
    Files.createTempDirectory(Files.createDirectories(Path.of("target")), "engine-write").toString

  private def run(query: String): QueryResult =
    val profile  = Profile("test", List(ConnectorConfig(name = "wvlet", `type` = "wvlet")))
    val workEnv  = WorkEnv(workDir, logLevel = LogLevel.WARN)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(workDir), workEnv = workEnv, dbType = DBType.Wvlet)
    )
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    val ctx = result
      .context
      .withCompilationUnit(unit)
      .withDebugRun(true)
      .newContext(Symbol.NoSymbol)
    val provider = SqlConnectorProvider(profile)
    try PlanExecutor(provider, profile, workEnv).execute(ExecutionPlanner.plan(unit, ctx), ctx)
    finally provider.close()

  private val rows =
    """from [
      |  [1, 'a,"b"', 1.5, true, '2024-01-02'::date, 12.34],
      |  [2, null, null, false, null, null]
      |] as t(id, name, score, flag, d, amt)""".stripMargin

  private val expected =
    """[[1, 'a,"b"', 1.5, true, '2024-01-02', '12.34'], [2, null, null, false, null, null]]"""

  for ext <- Seq("parquet", "csv", "json") do
    test(s"save to a .${ext} file and read it back") {
      run(s"""${rows}
             |save to 'out/t.${ext}'""".stripMargin).getError.foreach(e => throw e)
      // A separate run: the compiler reads JSON files for their schema when compiling `from`
      val result = run(s"""from 'out/t.${ext}'
                          |order by id
                          |test _.rows should be ${expected}""".stripMargin)
      result.getError.foreach(e => throw e)
    }

  for path <- Seq(
      "a.b.c.d/x.parquet",
      "x.a.b.c.parquet",
      "./v1.2.3/x.parquet",
      "sub/../x.parquet",
      s"${workDir}/v1.2.3.4/x.parquet"
    )
  do
    test(s"save and append to ${path.stripPrefix(workDir)}, whose dots separate no table names") {
      Files.createDirectories(Path.of(workDir, "sub"))
      for statement <- Seq("save", "append") do
        run(s"from [[1]] as t(a) ${statement} to '${path}'").getError.foreach(e => throw e)
      run(s"from '${path}' test _.rows should be [[1], [1]]").getError.foreach(e => throw e)
    }

  test("save to a new file with if not exists when its path has several dots") {
    run("from [[1]] as t(a) save to 'n.a.b.c.parquet' if not exists").getError.foreach(e => throw e)
    run("from 'n.a.b.c.parquet' test _.rows should be [[1]]").getError.foreach(e => throw e)
  }

  test("refuse a table name of four parts") {
    for statement <- Seq("save", "append") do
      val result = scala.util.Try(run(s"from [[1]] as t(a) ${statement} to a.b.c.d"))
      result.fold(Some(_), _.getError).map(_.getMessage).getOrElse("") shouldContain
        "A table name has at most a catalog, a schema, and a table: 'a.b.c.d'"
  }

  for (target, options) <- Seq(
      "t"                  -> "",
      "'out/keys.parquet'" -> "",
      "'out/keys.csv'"     -> "",
      "'out/keys/'"        -> " with format: 'parquet'"
    )
  do
    test(s"ask for names of two grouping keys named id before saving them to ${target}") {
      def query(keys: String) =
        s"""from [[1, 10]] as a(id, k)
           |join [[7, 20]] as b(id, v) on a.id < b.id
           |group by ${keys}
           |agg _.count as c
           |save to ${target}${options}""".stripMargin
      intercept[WvletLangException](run(query("a.id, b.id"))).getMessage shouldContain
        "Name the grouping keys: group by a.id as a_id, b.id as b_id"
      val result = run(s"""${query("a.id as a_id, b.id as b_id")}
                          |
                          |from ${target}
                          |test _.columns should be ['a_id', 'b_id', 'c']
                          |test _.rows should be [[1, 7, 1]]""".stripMargin)
      result.getError.foreach(e => throw e)
    }

  for target <- Seq("t", "'out/new-keys.parquet'", "'out/new-keys/'") do
    test(s"ask for names of two grouping keys named id before an append creates ${target}") {
      intercept[WvletLangException](run(s"""from [[1, 10]] as a(id, k)
               |join [[7, 20]] as b(id, v) on a.id < b.id
               |group by a.id, b.id
               |agg _.count as c
               |append to ${target}""".stripMargin)).getMessage shouldContain
        "Name the grouping keys: group by a.id as a_id, b.id as b_id"
    }

  test("append two grouping keys named id to a table by position") {
    val result = run("""from [[0, 0, 0]] as t(x, y, z)
                       |save to t
                       |
                       |from [[1, 10]] as a(id, k)
                       |join [[7, 20]] as b(id, v) on a.id < b.id
                       |group by a.id, b.id
                       |agg _.count as c
                       |append to t
                       |
                       |from t
                       |order by x
                       |test _.rows should be [[0, 0, 0], [1, 7, 1]]""".stripMargin)
    result.getError.foreach(e => throw e)
  }

  private def written(name: String): Path =
    val p = Path.of(workDir, "out", name)
    Files.createDirectories(p.getParent)
    p

  test("append a row on a line of its own to a file without a last line break") {
    for (name, text, row, expected) <- Seq(
        ("last.csv", "code,name\n007,bond", "['008', 'x']", "code,name\n007,bond\n008,x\n"),
        ("last.jsonl", "{\"id\":1}", "[2]", "{\"id\":1}\n{\"id\":2}\n"),
        ("ended.jsonl", "{\"id\":1}\n", "[2]", "{\"id\":1}\n{\"id\":2}\n")
      )
    do
      Files.writeString(written(name), text)
      run(s"from [${row}] append to 'out/${name}'").getError.foreach(e => throw e)
      Files.readString(written(name)) shouldBe expected
  }

  test("refuse to append to a JSON file whose rows aren't one object per line") {
    for text <- Seq("[{\"id\":1}]", "[\n{\"id\":1}\n]\n", "{\n  \"id\": 1\n}\n") do
      Files.writeString(written("whole.json"), text)
      intercept[WvletLangException] {
        run("from [[2]] append to 'out/whole.json'").getError.foreach(e => throw e)
      }.getMessage shouldContain "one JSON object per line"
      Files.readString(written("whole.json")) shouldBe text
  }

  test("keep the old file when a save fails") {
    for name <- Seq("kept.csv", "kept.json", "kept.parquet") do
      Files.writeString(written(name), "old")
      intercept[WvletLangException] {
        run(s"from [[1]] as t(id) save to 'out/${name}' with no_such_option: 'x'")
          .getError
          .foreach(e => throw e)
      }.getMessage shouldContain "no_such_option"
      Files.readString(written(name)) shouldBe "old"
  }

  test("save to the file that a symbolic link points to") {
    val file = written("linked.csv")
    val link = written("link.csv")
    Files.writeString(file, "old")
    Files.createSymbolicLink(link, file.getFileName)
    run("from [[1]] as t(id) save to 'out/link.csv'").getError.foreach(e => throw e)
    Files.isSymbolicLink(link) shouldBe true
    Files.readString(file) shouldBe "id\n1\n"
  }

  test("append to a Parquet file") {
    val result = run(s"""from [[1, 'a']] as t(id, name)
                        |save to 'out/append.parquet'
                        |
                        |from [[2, 'b']] as t(id, name)
                        |append to 'out/append.parquet'
                        |
                        |from [[3, 'c']] as t(id, name)
                        |append to 'out/new.parquet'
                        |
                        |from 'out/append.parquet'
                        |test _.rows should be [[1, 'a'], [2, 'b']]
                        |
                        |from 'out/new.parquet'
                        |test _.rows should be [[3, 'c']]""".stripMargin)
    result.getError.foreach(e => throw e)
  }

  test("save and append to a folder of Parquet files") {
    val result = run(s"""from [[1, 'a']] as t(id, name)
                        |save to 'out/folder/' with format: 'parquet', compression: 'zstd'
                        |
                        |from [[2, 'b']] as t(id, name)
                        |append to 'out/folder/'
                        |
                        |from [[3, 'c']] as t(id, name)
                        |append to 'out/folder'
                        |
                        |from [[4, 'd']] as t(id, name)
                        |append to 'out/new-folder/'
                        |
                        |from 'out/folder'
                        |order by id
                        |test _.rows should be [[1, 'a'], [2, 'b'], [3, 'c']]
                        |
                        |from 'out/new-folder'
                        |test _.rows should be [[4, 'd']]""".stripMargin)
    result.getError.foreach(e => throw e)
    val error = intercept[WvletLangException] {
      run("""from [[5, 'e']] as t(id, name)
            |save to 'out/folder/' with format: 'parquet'""".stripMargin)
        .getError
        .foreach(e => throw e)
    }
    error.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    error.getMessage shouldContain "the folder has files"
  }

  test("save and append nested columns to Parquet files and folders") {
    val rows   = "select id, [id, null] as l, {a: id, d: ['2024-01-02'::date]} as s"
    val checks = "select id, l[1] as x, s.a as a, s.d[1]::string as d"
    for (path, options) <- Seq(
        ("out/nested.parquet", ""),
        ("out/nested/", " with format: 'parquet'")
      )
    do
      run(s"""from [[1]] as t(id)
             |${rows}
             |save to '${path}'${options}
             |
             |from [[2]] as t(id)
             |${rows}
             |append to '${path}'""".stripMargin).getError.foreach(e => throw e)
      run(
        s"""from '${path.stripSuffix("/")}'
             |${checks}
             |order by id
             |test _.rows should be [[1, 1, 1, '2024-01-02'], [2, 2, 2, '2024-01-02']]"""
          .stripMargin
      ).getError.foreach(e => throw e)
  }

  test("reject an append that would lose a part of a nested value, keeping the file") {
    val path = "out/nested-append.parquet"
    run(s"""from [[1]] as t(id)
           |select {a: id, b: 'x'} as s, [id] as l
           |save to '${path}'""".stripMargin).getError.foreach(e => throw e)
    for columns <- Seq(
        "{a: id, b: 'x', c: 9} as s, [id] as l",
        "{x: 5} as s, [id] as l",
        "{A: 5, c: 1} as s, [id] as l",
        "{a: id, b: 'x'} as s, id as l"
      )
    do
      val error = intercept[WvletLangException] {
        run(s"from [[2]] as t(id) select ${columns} append to '${path}'")
          .getError
          .foreach(e => throw e)
      }
      error.getMessage shouldContain "doesn't fit its type"
    // Missing fields are NULL, and names match in any case
    run(s"from [[3]] as t(id) select {A: id} as s, [id] as l append to '${path}'")
      .getError
      .foreach(e => throw e)
    run(s"""from '${path}'
           |select s.a as a, s.b as b, l[1] as x
           |order by x
           |test _.rows should be [[1, 'x', 1], [3, null, 3]]""".stripMargin)
      .getError
      .foreach(e => throw e)
  }

  test("append rows to a CSV file without rewriting the existing text") {
    Files.createDirectories(Path.of(workDir, "out"))
    Files.writeString(Path.of(workDir, "out/codes.csv"), "code,name\n007,bond\n")
    run("""from [['008', 'trevelyan']] as t(code, name)
          |append to 'out/codes.csv'""".stripMargin).getError.foreach(e => throw e)
    Files.readString(Path.of(workDir, "out/codes.csv")) shouldBe
      "code,name\n007,bond\n008,trevelyan\n"
  }

  test("keep empty strings distinct from NULL in CSV") {
    run("""from [[1, ''], [2, null]] as t(id, s)
          |save to 'out/empty.csv'""".stripMargin).getError.foreach(e => throw e)
    Files.readString(Path.of(workDir, "out/empty.csv")) shouldBe "id,s\n1,\"\"\n2,\n"
  }

  for ext <- Seq("csv", "tsv") do
    test(s"read every row of a .${ext} file of one column back, nulls included") {
      run(s"""from [['a'], [null], ['b'], [null]] as t(s)
             |save to 'out/one.${ext}'""".stripMargin).getError.foreach(e => throw e)
      run(s"""from 'out/one.${ext}'
             |test _.rows should be [['a'], [null], ['b'], [null]]""".stripMargin)
        .getError
        .foreach(e => throw e)
    }

  test("append rows to a JSON lines file under the file's column names") {
    run("""from [[1, 'a']] as t(id, name)
          |save to 'out/append.jsonl'
          |
          |from [[2, 'b']] as t(x, y)
          |append to 'out/append.jsonl'""".stripMargin).getError.foreach(e => throw e)
    Files.readString(Path.of(workDir, "out/append.jsonl")) shouldBe
      "{\"id\":1,\"name\":\"a\"}\n{\"id\":2,\"name\":\"b\"}\n"
  }

  test("write timestamps to Parquet without a UTC adjustment") {
    run("""select '2024-01-02 03:04:05'::timestamp as ts
          |save to 'out/ts.parquet'""".stripMargin).getError.foreach(e => throw e)
    val field =
      wvlet.uni.cloud.parquet.Parquet.open(s"${workDir}/out/ts.parquet").schema.columns.head
    field.logicalType.toString shouldContain "false"
    val result = run("""from 'out/ts.parquet'
                       |test _.rows should be [['2024-01-02 03:04:05']]""".stripMargin)
    result.getError.foreach(e => throw e)
  }

  test("reject decimals wider than the column precision, keeping the file") {
    run("""from [[1.5]] as t(v)
          |save to 'out/dec.parquet'""".stripMargin).getError.foreach(e => throw e)
    val e = intercept[wvlet.lang.api.WvletLangException] {
      run("""from [[123.5]] as t(v)
            |append to 'out/dec.parquet'""".stripMargin)
    }
    e.getMessage shouldContain "doesn't fit"
    val result = run("""from 'out/dec.parquet'
                       |test _.rows should be [['1.5']]""".stripMargin)
    result.getError.foreach(e => throw e)
  }

  test("compress Parquet files with the compression option") {
    val result = run("""from [[1, 'a']] as t(id, name)
                       |save to 'out/zstd.parquet' with compression: 'zstd'
                       |
                       |from 'out/zstd.parquet'
                       |test _.rows should be [[1, 'a']]""".stripMargin)
    result.getError.foreach(e => throw e)
    val meta = wvlet.uni.cloud.parquet.Parquet.open(s"${workDir}/out/zstd.parquet").metadata
    meta.toString shouldContain "ZSTD"
  }

end WvletEngineFileWriteTest
