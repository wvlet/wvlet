package wvlet.lang.cli

import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

/** What `wvlet build` prints when it ends, on the JVM, Node.js, and Native */
class BuildReportTest extends UniTest:

  /** Run a `wvlet` command line, which throws when it fails */
  protected def execute(args: Array[String]): Unit = WvletCli.launcher.execute(args)

  private case class Output(out: String, failed: Boolean):
    /** The lines without what differs between runs: the run id, times, and padding */
    def lines: List[String] =
      out
        .linesIterator
        .map(
          _.replaceAll("run: \\w+", "run: ID")
            .replaceAll("\\b([0-9]+m )?[0-9.]+m?s\\b", "TIME")
            .replaceAll("(\\S) {2,}", "$1 ")
        )
        .toList

    def commands: List[String] =
      out
        .linesIterator
        .filter(_.contains("See the rows: "))
        .map(_.replaceFirst(".*See the rows: ", ""))
        .toList

  private class Project(files: (String, String)*):
    val dir: String = IO.createTempDirectory(prefix = "build-report").path
    files.foreach(write)

    def write(name: String, text: String): Unit =
      val path = IO.path(s"${dir}/${name}")
      path.parent.foreach(IO.createDirectoryIfNotExists)
      IO.writeString(path, text)

    def build(args: String*): Output = cli(("build" +: args) ++ Seq("-w", dir)*)

  private def cli(args: String*): Output =
    val out    = java.io.ByteArrayOutputStream()
    val failed =
      Console.withOut(out)(
        Console.withErr(java.io.ByteArrayOutputStream())(
          try
            execute(args.toArray)
            false
          catch
            case _: Exception =>
              true
        )
      )
    Output(out.toString, failed)

  /** The arguments that a shell takes from a command line */
  private def shellArgs(command: String): List[String] =
    val args                = List.newBuilder[String]
    val arg                 = StringBuilder()
    var quote: Option[Char] = None
    var i                   = 0
    while i < command.length do
      val c = command.charAt(i)
      quote match
        case Some(q) if c == q =>
          quote = None
        case Some('"') if "$`\\!".contains(c) =>
          fail(s"The shell expands ${c} in ${command}")
        case Some(_) =>
          arg += c
        case None if c == '"' || c == '\'' =>
          quote = Some(c)
        case None if c == '\\' =>
          i += 1
          arg += command.charAt(i)
        case None if c == ' ' =>
          args += arg.result()
          arg.clear()
        case None =>
          arg += c
      i += 1
    args += arg.result()
    args.result()

  /** The rows that a printed command shows */
  private def rowsOf(command: String): List[String] =
    val name :: args = shellArgs(command): @unchecked
    name shouldBe "wvlet"
    val r = cli(args ++ List("--format", "csv")*)
    r.failed shouldBe false
    r.out.linesIterator.drop(1).toList

  private def orders(config: String = ""): String =
    s"""type order_row = {
       |  id: int primary key
       |  status: string not null
       |}
       |
       |model orders extends order_row with { materialized: 'table'${config} } = {
       |  from 'orders.csv'
       |}
       |""".stripMargin

  private val totals =
    """model totals with { materialized: 'incremental', schema: 'marts' } = {
      |  from orders
      |  group by status
      |  agg _.count as n
      |}
      |""".stripMargin

  private val goodRows = "id,status\n1,new\n2,paid\n3,paid\n"
  private val badRows  = "id,status\n1,new\n2,paid\n2,paid\n3,it's lost\n"

  private def shop(rows: String, config: String = ""): Project = Project(
    "orders.csv" -> rows,
    "orders.wv"  -> orders(config),
    "totals.wv"  -> totals
  )

  private val statusTest =
    """-- Every status is known
      |from orders
      |where status not in ('new', 'paid') -- it's a closed list
      |test _.size should be 0
      |""".stripMargin

  test("print the relation, rows, and time of each model, and the totals") {
    val p = shop(goodRows)
    val r = p.build()
    r.failed shouldBe false
    r.lines shouldBe
      List(
        s"build (run: ID) in ${p.dir}/target/lstore:",
        "  main.orders 3 rows TIME",
        "  marts.totals 2 rows TIME full (first build)",
        "Built 2 models in TIME. Tests: 3 passed"
      )
  }

  test("print a model that nothing changed, and one that has an alias") {
    val p = Project("m.wv" -> """model base with { materialized: 'table', alias: 'base_v2' } = {
          |  from [[1]] as t(id)
          |}
          |
          |model kept with { materialized: 'incremental' } = {
          |  from raw.numbers
          |}
          |""".stripMargin)
    cli(
      "run",
      s"create database '${p
          .dir}/target/lstore/raw' as raw\n;\nfrom [[1], [2]] as t(n)\nsave to raw.numbers"
    ).failed shouldBe false
    p.build().failed shouldBe false
    val again = p.build()
    again.lines(1) shouldBe "  main.base_v2 (base) 1 row TIME"
    again.lines(2) shouldContain "main.kept"
    again.lines(2) shouldContain "no data"
    again.lines.last shouldBe "Built 2 models (1 unchanged) in TIME"
  }

  test("print commands that show all the rows of the failed tests, which weren't published") {
    val p = shop(badRows)
    p.write("tests/status.wv", statusTest)
    val r = p.build()
    r.failed shouldBe true
    val text = r.lines.mkString("\n")
    text shouldContain "test orders: id primary key: failed: 1 was not equal to 0"
    text shouldContain "  skipped: totals"
    text shouldContain "Build failed: 1 of 2 models built in TIME. Tests: 2 passed, 2 failed"
    r.lines.last shouldContain "Nothing was published"
    // The test isn't part of the command, which would fail
    r.commands.exists(_.contains("test _")) shouldBe false
    r.commands.map(rowsOf).toSet shouldBe Set(List("2,2"), List("3,it's lost"))
  }

  test("print a command that shows more rows than a box") {
    val p = shop((1 to 50).map(i => s"${i},lost").mkString("id,status\n", "\n", "\n"))
    p.write("tests/status.wv", statusTest)
    val command = p.build().commands.head
    command shouldContain "--format csv"
    cli(shellArgs(command).tail*).out.linesIterator.size shouldBe 51
  }

  test("keep the names and the conditions of a test in its command") {
    val p = Project(
      "m.wv" -> """type price_row = {
          |  `a$1`: int not null
          |  `order`: int not null
          |}
          |
          |model prices extends price_row with { materialized: 'table' } = {
          |  from [[null, 1, 'C:\\'], [2, null, 'b']] as t(`a$1`, `order`, path)
          |}
          |""".stripMargin,
      "t.wv" -> """from prices
          |where path = 'C:\\' -- the root
          |where `order` = 1
          |test _.size should be 0
          |""".stripMargin
    )
    val commands = p.build().commands
    commands.size shouldBe 3
    commands.exists(_.contains("the root")) shouldBe false
    commands.map(rowsOf(_).size) shouldBe List(1, 1, 1)
  }

  test("print no command for a history that wasn't published") {
    val p = Project(
      "rows.csv" -> "id,status\n1,new\n",
      "h.wv"     -> """type h_key = {
          |  id: int primary key
          |}
          |
          |model history extends h_key with { materialized: 'snapshot' } = {
          |  from 'rows.csv'
          |}
          |""".stripMargin,
      "t.wv" ->
        "from history\ngroup by id\nagg _.count as n\nwhere n > 1\ntest _.size should be 0\n"
    )
    p.build().failed shouldBe false
    p.write("rows.csv", "id,status\n1,paid\n")
    val r = p.build()
    r.failed shouldBe true
    r.out shouldContain "test t.wv:"
    r.commands shouldBe Nil
  }

  test("read the built table for the rows of a test that only warns") {
    val p = shop(badRows, ", test_severity: 'warn'")
    val r = p.build()
    r.failed shouldBe false
    r.lines.last shouldBe "Built 2 models in TIME. Tests: 2 passed, 1 warned"
    r.commands.size shouldBe 1
    r.commands.head.contains("--inline") shouldBe false
    p.write("orders.csv", goodRows)
    rowsOf(r.commands.head) shouldBe List("2,2")
  }

  test("run the whole file of a test that needs its other statements") {
    val p = shop(badRows)
    p.write(
      "tests/known.wv",
      "val known = 'paid'\n\nfrom orders\nwhere status != known\ntest _.size should be 0\n"
    )
    val command = p.build().commands.find(_.contains("known.wv")).get
    command shouldContain "-f tests/known.wv"
    val shown = cli(shellArgs(command).tail*)
    shown.out shouldContain "it's lost"
    shown.out shouldContain "new"
  }

  test("tell how to see the SQL of a model that fails, and what was skipped") {
    val p = shop(goodRows)
    p.write(
      "bad.wv",
      "model bad with { materialized: 'table' } = {\n  from orders\n  select status::int as n\n}\n"
    )
    p.write("next.wv", "model next_one with { materialized: 'table' } = {\n  from bad\n}\n")
    val r = p.build()
    r.failed shouldBe true
    r.lines.find(_.startsWith("  bad: failed: ")).isDefined shouldBe true
    r.lines.contains("  skipped: next_one") shouldBe true
    val hint = r.out.linesIterator.find(_.contains("See its SQL: ")).get
    val sql  = cli(shellArgs(hint.replaceFirst(".*See its SQL: ", "")).tail*)
    sql.failed shouldBe false
    sql.out shouldContain "-- bad"
  }

  test("stay short with many models that nothing changed") {
    val p = Project()
    cli(
      "run",
      s"create database '${p
          .dir}/target/lstore/raw' as raw\n;\nfrom [[1], [2]] as t(n)\nsave to raw.numbers"
    ).failed shouldBe false
    p.write(
      "m.wv",
      (1 to 12)
        .map(i => s"model m${i} with { materialized: 'incremental' } = {\n  from raw.numbers\n}\n")
        .mkString("\n")
    )
    p.build().lines.size shouldBe 14
    p.build().lines.tail shouldBe
      List("  12 models unchanged: no data", "Built 12 models (12 unchanged) in TIME")
  }

end BuildReportTest
