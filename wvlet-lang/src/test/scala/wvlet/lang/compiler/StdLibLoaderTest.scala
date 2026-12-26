package wvlet.lang.compiler

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.skill.SkillEnv
import wvlet.uni.test.UniTest

import scala.util.control.NonFatal

/** Compiling only the used files of the standard library gives the same as compiling all of them */
class StdLibLoaderTest extends UniTest:

  private def newCompiler(
      dbType: DBType,
      wholeStdLib: Boolean,
      folder: String,
      folders: List[String] = Nil
  ): Compiler =
    val c = Compiler(
      CompilerOptions(
        sourceFolders = folders,
        workEnv = WorkEnv(folder),
        dbType = dbType,
        logDiagnostics = false
      )
    )
    if wholeStdLib then
      c.loadWholeStdLib()
    c

  private def orError(body: => String): String =
    try
      body
    catch
      case e: WvletLangException =>
        s"${e.statusCode}: ${e.getMessage}"
      case NonFatal(e) =>
        e.toString
      case _: StackOverflowError =>
        "stack overflow"

  // Generated names have a number that depends on what was compiled before
  private def normalize(s: String): String = s
    .replaceAll("\\b(__query|_t)_?\\d+", "$1")
    .replaceAll("\\b[0-9a-hjkmnp-tv-z]{26}\\b", "<ulid>")

  private def resultOf(unit: CompilationUnit, result: CompileResult): String =
    val ctx = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    val sql = orError(GenSQL.generateSQL(unit)(using ctx))
    normalize(
      List(
        unit.lastError.map(_.getMessage).getOrElse(""),
        unit.typerErrors.map(e => s"${e.severity} ${e.message}").mkString("\n"),
        unit.resolvedPlan.pp,
        sql
      ).mkString("\n----\n")
    )

  private def compileAlone(u: CompilationUnit, dbType: DBType, folder: String, whole: Boolean) =
    val unit = CompilationUnit(SourceFile.fromString(u.fileName, u.sourceFile.getContentAsString))
    normalize(orError(resultOf(unit, newCompiler(dbType, whole, folder).compileSingleUnit(unit))))

  private val dbTypes = List(DBType.DuckDB, DBType.Trino, DBType.Wvlet, DBType.Snowflake)

  // WVLET_STDLIB_LOADER=all compiles all files in all dialects. Otherwise, a sample
  private val compilesAll      = SkillEnv.get("WVLET_STDLIB_LOADER").contains("all")
  private val foldersToCompile =
    if compilesAll then
      List(
        "basic",
        "neg",
        "engine-neg",
        "wvlet-engine",
        "trino",
        "td-trino",
        "tpch",
        "tpcds",
        "cdp_simple",
        "cdp_behavior",
        "sql",
        "dbt",
        "incremental",
        "cdp-bench"
      )
    else
      List("basic", "neg")

  foldersToCompile.foreach { name =>
    test(s"should compile the files of spec/${name} to the same plans and SQL") {
      val folder = s"spec/${name}"
      val units  = SourceIO
        .listSourceFilesRecursively(folder)
        .map(f => CompilationUnit(SourceFile.fromFile(f)))
      units.nonEmpty shouldBe true
      val differing =
        for
          (u, i) <- units.zipWithIndex
          if compilesAll || i % 4 == 0
          dbType <-
            if compilesAll then
              dbTypes
            else
              List(dbTypes(i / 4 % dbTypes.size))
          expected = compileAlone(u, dbType, folder, whole = true)
          actual   = compileAlone(u, dbType, folder, whole = false)
          if expected != actual
        yield
          val at = expected.zip(actual).indexWhere(_ != _).max(0)
          debug(
            s"${u.fileName}: ${expected.drop(at - 80).take(300)}\n<=>\n${actual
                .drop(at - 80)
                .take(300)}"
          )
          s"${u.fileName} in ${dbType}: ${expected.slice(at - 40, at + 120)} <=> ${actual.slice(
              at - 40,
              at + 120
            )}"
      differing.toList shouldBe Nil
    }
  }

  test("should compile a folder to the same plans and SQL") {
    def results(whole: Boolean): Map[String, String] =
      val c      = newCompiler(DBType.DuckDB, whole, "spec/basic", List("spec/basic"))
      val result = c.compile()
      result.units.filterNot(_.isPreset).map(u => u.fileName -> resultOf(u, result)).toMap
    val expected = results(whole = true)
    val actual   = results(whole = false)
    actual.keySet shouldBe expected.keySet
    expected.keys.toList.sorted.filter(k => expected(k) != actual(k)) shouldBe Nil
  }

  private def compileQuery(query: String, dbType: DBType, whole: Boolean): String = compileAlone(
    CompilationUnit.fromWvletString(query),
    dbType,
    ".",
    whole
  )

  test("should find the same definition when the file of another engine is loaded first") {
    // Only Trino has approx_percentile, and both engines have random
    val query =
      "from [[1], [2]] as t(x) select approx_percentile(x, 0.5) as p, random() as r, sha1('a') as s"
    dbTypes.foreach { dbType =>
      compileQuery(query, dbType, whole = false) shouldBe compileQuery(query, dbType, whole = true)
    }
  }

  test("should report the same errors") {
    List(
      "select 'a'.uper",
      "from [[1]] as t(x) select x.no_such_method",
      "from [[1]] as t(x) select no_such_function(x)",
      "from wv_tabels",
      "from [[1]] as t(x) select approx_distinct(x)"
    ).foreach { query =>
      dbTypes.foreach { dbType =>
        compileQuery(query, dbType, whole = false) shouldBe
          compileQuery(query, dbType, whole = true)
      }
    }
  }

  private def usedFiles(queries: String*): Set[String] =
    val compiler = newCompiler(DBType.DuckDB, wholeStdLib = false, ".")
    val results  = queries.map { q =>
      val unit   = CompilationUnit.fromWvletString(q)
      val result = compiler.compileSingleUnit(unit)
      resultOf(unit, result)
      result
    }
    results
      .last
      .context
      .global
      .getAllCompilationUnits
      .filter(u => u.isPreset && u.unresolvedPlan.nonEmpty)
      .map(_.relativeFilePath.stripPrefix("standard/"))
      .toSet

  test("should parse only the files with the names that a query uses") {
    usedFiles("select 1 as a") shouldBe Set("any.wv", "catalog.wv")
    val ofUpper = usedFiles("select 'a'.upper as a")
    ofUpper shouldContain "string.wv"
    ofUpper.contains("timestamp.wv") shouldBe false
  }

  test("should load more files for a later query of the same compiler") {
    usedFiles("select 1 as a", "select 'a'.upper as a") shouldContain "string.wv"
  }

end StdLibLoaderTest
