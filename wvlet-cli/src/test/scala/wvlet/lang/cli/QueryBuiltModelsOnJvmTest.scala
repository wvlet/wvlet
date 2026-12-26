package wvlet.lang.cli

import wvlet.lang.compiler.SharedAppendLogHandler
import wvlet.lang.compiler.typer.Typer
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IO
import wvlet.uni.log.FileLogHandlerConfig
import wvlet.uni.log.LogFormatter.BareFormatter
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest

/**
  * The JVM `wvlet run` and REPL compile on their own path, so they need these cases of
  * QueryBuiltModelsTest too
  */
class QueryBuiltModelsOnJvmTest extends UniTest:

  private def captured(body: => Unit): (String, String) =
    val out = java.io.ByteArrayOutputStream()
    val err = java.io.ByteArrayOutputStream()
    Console.withOut(out)(Console.withErr(err)(body))
    (out.toString, err.toString)

  private def linesLoggedByTyper(body: => Unit): List[String] =
    val file    = FileSystem.createTempDirectory("typer-log") / "out.log"
    val handler = SharedAppendLogHandler(
      FileLogHandlerConfig(file).withFormatter(BareFormatter).noRotation
    )
    val logger = Logger(Typer.getClass.getName.stripSuffix("$"))
    logger.addHandler(handler)
    try
      body
      FileSystem.readString(file).linesIterator.toList
    finally
      logger.clearHandlers
      handler.close()

  test("read the built table of a model that reads another model's table by its schema") {
    val dir = IO.createTempDirectory(prefix = "built-models-jvm").path
    def write(name: String, text: String): Unit = IO.writeString(IO.path(s"${dir}/${name}"), text)
    def run(query: String): (String, String)    = captured(
      WvletMain.main(Array("run", query, "-w", dir, "--format", "csv"))
    )
    def repl(queries: String*): (String, String) = captured(
      WvletREPLMain.main(Array("-w", dir) ++ queries.flatMap(q => Seq("-c", q)))
    )
    def labels(kind: String, column: String = "label"): String =
      s"""model ${kind}_labels with { materialized: '${kind}' } = {
         |  from marts.orders
         |  add amount::string + customer as label
         |  select ${column}
         |}
         |""".stripMargin
    val kinds = List("table", "incremental")

    write("orders.csv", "customer,amount\na,1\nb,3\n")
    write(
      "orders.wv",
      "model orders with { materialized: 'table', schema: 'marts' } = {\n  from 'orders.csv'\n}\n"
    )
    kinds.foreach(kind => write(s"${kind}.wv", labels(kind)))
    captured(WvletMain.main(Array("build", "-w", dir)))

    for
      kind       <- kinds
      (out, err) <- List(run(s"from ${kind}_labels"), repl(s"from ${kind}_labels"))
    do
      out shouldContain "3b"
      err shouldContain s"Read built table ${kind}_labels (built "
      err.contains("Ran ") shouldBe false

    // The user's own query has the types of the table
    val typed = "from marts.orders select amount::string + customer as label"
    run(typed)._1.linesIterator.toList shouldBe List("label", "1a", "3b")
    // Also after the REPL planned the models without them
    repl("from table_labels", typed)._1.split("3b").size shouldBe 3

    // Planning the models as a build does tells nothing twice
    write("wrong_column.wv", "model wrong_column = {\n  from 'orders.csv'\n  select no_such\n}\n")
    linesLoggedByTyper(run("from table_labels")).count(_.contains("in wrong_column.wv")) shouldBe 1

    kinds.foreach(kind => write(s"${kind}.wv", labels(kind, "label.upper as label")))
    for
      kind       <- kinds
      (out, err) <- List(run(s"from ${kind}_labels"), repl(s"from ${kind}_labels"))
    do
      out shouldContain "3B"
      err shouldContain s"Ran ${kind}_labels from the definition changed since the build"
  }

end QueryBuiltModelsOnJvmTest
