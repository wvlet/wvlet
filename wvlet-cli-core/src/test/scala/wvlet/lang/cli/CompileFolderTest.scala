package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.cli.CliRuns.*
import wvlet.uni.test.UniTest

class CompileFolderTest extends UniTest:

  private val users =
    "users.wv" -> "model users = {\n  from [[1, 'a@x', 10]] as t(id, email, age)\n}"

  private case class Check(output: String, failed: Boolean):
    def lines: List[String] = output.linesIterator.toList

    /** The places of the errors and warnings, in the order of the output */
    def places: List[String] = lines.filter(_.contains("--> ")).map(_.trim.stripPrefix("--> "))

  private def compile(dir: String, options: String*): Check =
    var failed = false
    val output = printed {
      try
        WvletCli.execute(WvletCli.launcher, (Seq("compile", "-w", dir) ++ options).toArray)
      catch
        case e: Throwable
            if Iterator
              .iterate(e)(_.getCause)
              .takeWhile(_ != null)
              .exists {
                case _: WvletCliCommands.ReportedFailure =>
                  true
                case _ =>
                  false
              } =>
          failed = true
    }
    Check(output, failed)

  test("list the errors of several broken files in one run") {
    val dir = newFolder(
      users,
      "good.wv"        -> "from users select id",
      "syntax1.wv"     -> "from users select count(id\n",
      "sub/syntax2.wv" -> "from users\nwhere where age\n",
      "sub/badcol.wv"  -> "from users\nselect emial, id\n\nfrom users\nselect idd\n"
    )
    val c = compile(dir)
    c.failed shouldBe true
    c.places.toSet shouldBe
      Set("syntax1.wv:1:24", "sub/syntax2.wv:2:7", "sub/badcol.wv:2:8", "sub/badcol.wv:5:8")
    c.output shouldContain "[COLUMN_NOT_FOUND] Column not found: emial (available: id, email, age)"
    c.lines.last shouldBe "Checked 5 .wv files: 4 errors in 3 files"
  }

  test("print no SQL and succeed for a folder without errors") {
    val dir = newFolder(users, "deep/without/query/q.wv" -> "from users select id")
    compile(dir) shouldBe Check("Checked 2 .wv files: no errors\n", false)
  }

  test("list tables that no file defines as not checked") {
    val dir = newFolder(
      "a.wv" -> "from orders select anything",
      "b.wv" -> "with o as { from orders }\nfrom o join sales.payments on o.id = payments.id"
    )
    val c = compile(dir)
    c.failed shouldBe false
    c.places shouldBe Nil
    c.lines.filter(_.startsWith("  ")) shouldBe
      List("  orders (a.wv:1, b.wv:1)", "  sales.payments (b.wv:2)")
    c.lines.last shouldBe "Checked 2 .wv files: no errors"
  }

  test("check columns with the tables of an imported catalog") {
    val dir = newFolder(
      "catalog/memory/main.wv" ->
        "table orders in memory.main = {\n  id: long\n  price: double\n}\n",
      "q.wv"     -> "from orders select pric",
      "other.wv" -> "from memory.main.new_table select x"
    )
    val c = compile(dir)
    c.places shouldBe List("q.wv:1:20")
    c.output shouldContain "  memory.main.new_table (other.wv:1)"
  }

  test("say when an error may come from a broken definition in another file") {
    val dir = newFolder(
      users,
      "defs.wv" ->
        "model broken = {\n  from users select count(id\n}\n\nmodel fine = {\n  from users select id\n}\n",
      "f.wv"    -> "def f(x:int):int = x +",
      "uses.wv" ->
        "from broken select id\n\nfrom fine select nope\n\nfrom users select f(id) as y, zzz"
    )
    val c = compile(dir)
    c.places shouldBe List("defs.wv:2:26", "f.wv:1:23", "uses.wv:3:18", "uses.wv:5:31")
    c.output shouldContain "  broken (uses.wv:1): its definition in defs.wv has an error"
    c.lines.count(_.contains("= note: it uses")) shouldBe 1
    c.output shouldContain "= note: it uses f of f.wv, which has an error"
  }

  test("not take the words of a comment or of a .sql file for broken definitions") {
    val dir = newFolder(
      "a.wv"  -> "-- Reads table orders by day\nfrom orders select count(id",
      "b.wv"  -> "from orders\n\nfrom items",
      "c.sql" -> "create table items (id int;"
    )
    val c = compile(dir)
    c.output shouldNotContain "has an error"
    c.output shouldContain "  items (b.wv:3)\n  orders (b.wv:1)"
  }

  test("ask no server for the tables of a profile's catalogs") {
    val lake = ConnectorConfig(
      name = "lake",
      `type` = "iceberg_rest",
      // Nothing listens there, so a request would fail the check
      properties = Map("uri" -> "http://127.0.0.1:1")
    )
    val engine  = ConnectorConfig(name = "wvlet", `type` = "wvlet")
    val profile = Profile(name = "p", connectors = List(engine, lake)).withHostedCatalogs()
    val dir     = newFolder("a.wv" -> "from lake.sales.orders select id")
    val check   = WvletCliCompiler(WvletCliCompileOption(workFolder = dir), profile).checkFolder
    check.problems shouldBe Nil
    check.unknownTables.map(_.name) shouldBe List("lake.sales.orders")
  }

  test("find the errors behind one that stops the typer") {
    val dir = newFolder(
      users,
      "m.wv" ->
        "model m = {\n  from [[[1, 2]]] as t(xs) select xs.nosuch\n}\n\nfrom users select typo\n\nfrom [[[1]]] as t(xs) select xs.other",
      "n.wv" -> "from m select a\n\nfrom users select typo2"
    )
    compile(dir).places shouldBe List("m.wv:2:37", "m.wv:5:19", "m.wv:7:32", "n.wv:3:19")
  }

  test("report a missing file at the line that reads it") {
    val dir = newFolder("a.wv" -> "from 'no.json' select a\n\nfrom 'no_query.wv'")
    val c   = compile(dir)
    c.places shouldBe List("a.wv:1:6", "a.wv:3:6")
    c.output shouldContain "no_query.wv is not found"
  }

  test("report models that read themselves once") {
    val dir = newFolder(
      "a.wv" -> "model a = {\n  from b\n}",
      "b.wv" -> "model b = {\n  from a\n}",
      "c.wv" -> "model c = {\n  with d as { from [[1]] as t(id) }\n  from d\n}",
      "d.wv" -> "model d = {\n  from c\n}"
    )
    val c = compile(dir)
    c.places shouldBe List("a.wv:1:1")
    c.output shouldContain "Recursive model reference detected: a -> b -> a"
  }

  test("warn of a name that two files define") {
    val dir = newFolder(
      users,
      "sub/users.wv" -> "model users = {\n  from [[1]] as t(x)\n}",
      "q.wv"         -> "from users"
    )
    val c = compile(dir)
    c.failed shouldBe false
    c.output shouldContain
      "warning: 'users' is defined in sub/users.wv, users.wv. The definition in sub/users.wv is used"
    c.places shouldBe List("users.wv")
    c.lines.last shouldBe "Checked 3 .wv files: no errors, 1 warning"
  }

  test("name the files and folders that the check leaves out") {
    val dir = newFolder(
      users,
      "etl.sql"             -> "select from from",
      "ok.sql"              -> "select 1",
      "nested/wvlet.json"   -> "{}",
      "nested/q.wv"         -> "from (",
      "spec/q.wv"           -> "from (",
      ".cache/q.wv"         -> "from (",
      "node_modules/m/q.wv" -> "from ("
    )
    val c = compile(dir)
    c.failed shouldBe false
    c.lines.filter(_.startsWith("  ")) shouldBe List("  etl.sql", "  nested/", "  spec/")
    compile(s"${dir}/spec").places shouldBe List("q.wv:1:6")
  }

  test("say that a folder has no .wv file") {
    val dir = newFolder("a.sql" -> "select 1")
    compile(dir) shouldBe Check(s"No .wv file to check in ${dir} or below\n", false)
    intercept[WvletLangException](compile(s"${dir}/none")).getMessage shouldContain "No such folder"
  }

  test("print the SQL of a file or a query as before") {
    val dir = newFolder(users, "q.wv" -> "from users select id")
    runCli("compile", "-w", dir, "-f", "q.wv") shouldContain "select id"
    runCli("compile", "-w", dir, "from users select email") shouldContain "select email"
  }

  test("convert SQL beside a broken .wv file") {
    val dir = newFolder("broken.wv" -> "from (", "q.sql" -> "select a from t where b > 1")
    runCli("convert", "-w", dir, "select 1 as a") shouldContain "select 1 as a"
    runCli("convert", "-w", dir, "-f", "q.sql") shouldContain "where b > 1"
    intercept[WvletLangException](runCli("convert", "-w", dir, "-f", "broken.wv"))
      .getMessage shouldContain "already in Wvlet"
  }

  test("convert reads the SQL dialect of the target") {
    val sql = "select xs[1] as x from t"
    runCli("convert", "-t", "hive", sql) shouldNotBe runCli("convert", "-t", "duckdb", sql)
  }

  test("convert refuses options without an effect") {
    Seq("--strict", "--catalog=c", "--schema=s", "--var=a=b").foreach { o =>
      intercept[Throwable](checkOnly(Seq("convert", o, "select 1")))
    }
  }

end CompileFolderTest
