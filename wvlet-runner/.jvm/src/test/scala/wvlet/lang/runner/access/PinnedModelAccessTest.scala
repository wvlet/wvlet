package wvlet.lang.runner.access

import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.runner.PlanExecutor
import wvlet.lang.runner.connector.SqlConnectorProvider

/** `model m in <connector>` reads the tables of that connector, whichever one is active */
class PinnedModelAccessTest extends SeveralConnectors:
  private val catalogOf = Map("w1" -> "wvlet", "w2" -> "w2cat", "duck" -> "memory")
  private val engines   = Set("w1", "w2")

  private var models = 0

  // Definitions of an earlier statement stay in the session, so each query names its own
  private def withOwnNames(query: String): String =
    models += 1
    query.replaceAll("\\b([mn])\\b", s"$$1${models}")

  // The rows, or the error
  private def answer(user: Principal, query: String): Either[WvletLangException, Seq[String]] =
    try
      Right(run(user, withOwnNames(query)))
    catch
      case e: WvletLangException =>
        Left(e)

  /** A query over `model m in <pin>`, and what an admin gets: None for a refusal */
  private case class Case(query: String, expected: Option[Seq[String]])

  private def casesOf(active: String, pin: String): Seq[Case] =
    val own                    = catalogOf(pin)
    val here                   = catalogOf(active)
    val m                      = s"model m in ${pin} = { from t }\n"
    val twoEngines             = engines(active) && engines(pin) && active != pin
    val other                  = Seq("w1", "w2", "duck").filter(_ != pin)
    def unlessTwo(row: String) = Option.when(!twoEngines)(Seq(row))
    Seq(
      Case(m + "from m", Some(Seq(own))),
      Case(s"model m in ${pin} = { from main.t }\nfrom m", Some(Seq(own))),
      Case(m + "model n = { from m }\nfrom n", Some(Seq(own))),
      Case(m + s"model n in ${pin} = { from m }\nfrom n", Some(Seq(own))),
      Case(m + "with c as { from m }\nfrom c", Some(Seq(own))),
      Case(m + "from m as a join m as b on a.v = b.v select a.v", Some(Seq(own))),
      Case(
        s"model m(k: string) in ${pin} = { from t where v = k }\n" +
          s"model n(j: string) = { from m(j) }\nfrom n('${own}')",
        Some(Seq(own))
      ),
      Case(m + "val q = { from m }\nfrom [[q]] as r(v)", Some(Seq(own))),
      Case(
        m + "from t as a cross join m as b select a.v as x, b.v as y",
        unlessTwo(s"${here},${own}")
      ),
      Case(
        m + "from duck.t as a cross join m as b select a.v as x, b.v as y",
        Some(Seq(s"memory,${own}"))
      ),
      Case(
        m + "from t where v in (from m) select v",
        if twoEngines then
          None
        else
          Some(Seq(here).filter(_ == own))
      )
    ) ++ other.map(o => Case(m + s"model n in ${o} = { from m }\nfrom n", None))

  end casesOf

  test("should read a pinned model on its connector") {
    createTables()
    for
      active <- Seq("w1", "w2", "duck")
      pin    <- Seq("w1", "w2", "duck")
      c      <- casesOf(active, pin)
    do
      run(admin, s"use connector ${active}")
      val rows = answer(admin, c.query)
      (active, c.query, rows.toOption) shouldBe (active, c.query, c.expected)
      rows
        .left
        .foreach(e =>
          Set(StatusCode.NOT_IMPLEMENTED, StatusCode.INVALID_ARGUMENT) shouldContain e.statusCode
        )
      for catalog <- catalogOf.values.toSeq :+ "d2" do
        val seen = answer(owner(catalog), c.query)
        // Never a row of another catalog
        val others = seen.getOrElse(Nil).flatMap(_.split(",")).filter(_ != catalog)
        (active, c.query, catalog, others) shouldBe (active, c.query, catalog, Nil)
        // The owner of all that the query reads gets the rows. The check takes the name of a `with`
        // query for a table, and refuses some who may read what it reads
        if !c.query.contains("with ") &&
          c.expected.exists(rs => rs.nonEmpty && rs.forall(_.split(",").forall(_ == catalog)))
        then
          (active, c.query, seen.left.map(_.getMessage)) shouldBe
            (active, c.query, Right(c.expected.get))
  }

  test("should read bare names beside another connector's tables on the active engine") {
    for active <- Seq("w1", "w2") do
      run(admin, s"use connector ${active}")
      run(admin, "from t as a cross join duck.t as b select a.v as x, b.v as y") shouldBe
        Seq(s"${catalogOf(active)},memory")
  }

  test("should save the rows of a pinned model, or refuse") {
    var count = 0
    for
      active <- Seq("w1", "w2", "duck")
      pin    <- Seq("w1", "w2", "duck")
      nested <- Seq(false, true)
    do
      count += 1
      val out    = s"saved${count}"
      val models =
        if nested then
          s"model m in ${pin} = { from t }\nmodel n = { from m }\nfrom n"
        else
          s"model m in ${pin} = { from t }\nfrom m"
      run(admin, s"use connector ${active}")
      val saved = answer(admin, s"${models} save to ${out}")
      val rows  = saved.map(_ => run(admin, s"from ${out}"))
      if active == pin || engines(active) && pin == "duck" then
        (active, models, rows.left.map(_.getMessage)) shouldBe
          (active, models, Right(Seq(catalogOf(pin))))
      else
        (active, models, rows.left.map(_.statusCode)) shouldBe
          (active, models, Left(StatusCode.NOT_IMPLEMENTED))
  }

  test("should run a stage over a pinned model only on its connector") {
    var count = 0
    for
      stage <- Seq("w1", "w2")
      pin   <- Seq("w1", "w2", "duck")
    do
      count += 1
      val out = s"staged${count}"
      run(admin, "use connector w1")
      try
        run(
          admin,
          withOwnNames(
            s"model m in ${pin} = { from t }\nflow ${out}_flow = {\n" +
              s"  stage a in ${stage} = from m save to ${out}\n}\nrun flow ${out}_flow"
          )
        )
      catch
        case e: WvletLangException =>
      run(admin, s"use connector ${stage}")
      val rows =
        try
          run(admin, s"from ${out}")
        catch
          case e: WvletLangException =>
            Nil
      (stage, pin, rows) shouldBe (stage, pin, Seq(catalogOf(pin)).filter(_ => stage == pin))
  }

  test("should refuse a model of another connector in the executor of the npm and Native CLIs") {
    val planExecutor = PlanExecutor(SqlConnectorProvider(profile), profile, workEnv)
    try
      def runThere(text: String): Seq[String] =
        compiler.setAccessControl(admin, access)
        val unit    = CompilationUnit.fromWvletString(withOwnNames(text))
        val result  = compiler.compileSingleUnit(unit)
        val context = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
        rowsOf(planExecutor.execute(ExecutionPlanner.plan(unit, context), context))
      run(admin, "use connector w1")
      runThere("from [['here']] as r(v) save to t")
      runThere("model m in w1 = { from t }\nfrom m") shouldBe Seq("here")
      for query <- Seq("from m", "model n = { from m }\nfrom n") do
        val e = intercept[WvletLangException](runThere(s"model m in w2 = { from t }\n${query}"))
        e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
        e.getMessage shouldContain "runs on w2"
    finally
      planExecutor.close()
  }

  test("should report a cycle of models over two connectors") {
    run(admin, "use connector w1")
    val e = intercept[WvletLangException](
      run(
        admin,
        "model ring1 in w1 = { from ring2 }\nmodel ring2 in w2 = { from ring1 }\nfrom ring1"
      )
    )
    e.statusCode shouldBe StatusCode.RECURSIVE_MODEL_REFERENCE
  }

  test("should create a view over a `with` query") {
    run(admin, "use connector duck")
    run(admin, "with c as { from t }\nfrom c save as view with_view")
    run(admin, "from with_view") shouldBe Seq("memory")
    val e = intercept[WvletLangException](
      run(admin, "with c as { from w1.t }\nfrom c save as view other_view")
    )
    e.getMessage shouldContain "reads only that connector's tables"
  }

  test("should ask for a built table only for the connector that reads it") {
    run(admin, "use connector w1")
    val asked = scala.collection.mutable.ListBuffer.empty[Option[String]]
    compiler.setAccessControl(admin, access)
    val unit = CompilationUnit.fromWvletString(
      "model built_n = { from t }\nmodel over_n in duck = { from built_n }\n" +
        "from t as a cross join over_n as b select a.v as x, b.v as y"
    )
    val global = compiler.compileSingleUnit(unit).context.global
    global.builtModelOf =
      (m, _, connector) =>
        if m.name.name == "built_n" then
          asked += connector
        None
    try rowsOf(executor.executeSingle(unit, global.getContextOf(unit))) shouldBe Seq("wvlet,memory")
    finally global.builtModelOf = (_, _, _) => None
    asked.distinct.toList shouldBe List(Some("duck"))
  }

end PinnedModelAccessTest
