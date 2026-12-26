package wvlet.lang.runner

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.compiler.Name
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.expr.SingleQuoteString
import wvlet.lang.model.plan.FlowDef
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/** The examples of the flow page of the docs, with what they need to run */
object FlowDocCases:
  private val page = "website/docs/syntax/flow.md"

  /** Text in the examples that are only compiled, because running them needs more than an engine */
  val compiledOnly: List[String] = List("wait(7d)", "activity '", "sh\"")

  val tables: List[(String, String)] =
    val idName = "[[1, 'a'], [2, 'b']] as t(id, name)"
    List(
      "api_source",
      "backup_api",
      "backup_source",
      "data",
      "logs",
      "primary_api",
      "source",
      "warehouse"
    ).map(_ -> idName) ++
      List(
        "users" -> """[
            |  [1, 'Ann', 'ann@example.com', 30, true, 'premium', 80],
            |  [2, 'Bob', 'bob@example.com', 10, false, 'basic', 20]
            |] as t(user_id, name, email, age, active, segment_id, score)""".stripMargin,
        "events_us"        -> "[[1, '2026-01-01']] as t(user_id, event_time)",
        "events_eu"        -> "[[2, '2026-01-02']] as t(user_id, event_time)",
        "archive_table"    -> "[[3]] as t(id)",
        "landing"          -> "[[1, 10], [2, 80]] as t(event_id, arrival_min)",
        "events"           -> "[[1, 10]] as t(event_id, arrival_min)",
        "sales"            -> "[['2026-01-01', 'us', 10]] as t(sales_date, region, amount)",
        "landing_files"    -> "[['orders', 'ready']] as t(table_name, status)",
        "customer_list"    -> "[[1, 'high']] as t(customer_id, priority)",
        "new_events"       -> (1 to 1001).map(i => s"[${i}]").mkString("[", ", ", "] as t(id)"),
        "failures"         -> "[['earlier failure']] as t(message)",
        "source.customers" -> "[[1, true]] as t(id, valid)",
        "source.orders"    -> "[[1, true]] as t(id, valid)"
      )

  end tables

  val arguments: Map[String, Expression] = Map(
    "cutoff"  -> LongLiteral(90, "90", NoSpan),
    "segment" -> SingleQuoteString("premium", NoSpan)
  )

  /** Flows that examples name and the page doesn't define */
  private val otherFlows = Map("ingestion" -> "flow ingestion = { stage load = from data }")

  /** Stages that don't run when their upstream stages and flows succeed */
  val skippedStages = Map(
    "resilient_pipeline" -> Set("fallback"),
    "complex_triggers"   -> Set("alert"),
    "daily_etl"          -> Set("alert"),
    "recovery"           -> Set("alert", "log"),
    "etl_recovery"       -> Set("notify")
  )

  val snippets          = DocSnippet.extract(page, FileSystem.readString(IOPath.parse(page)))
  private val flowStart = """^flow (\w+)""".r
  private val flowUse   = """(?:depends on|run flow|if|->) (\w+)""".r

  /** The flows that the example defines */
  def flowNames(code: String): List[String] =
    code.linesIterator.flatMap(l => flowStart.findFirstMatchIn(l).map(_.group(1))).toList

  /** The definitions of the flows that the example only names */
  private def contextOf(code: String): Option[String] =
    val own = flowNames(code)
    flowUse
      .findAllMatchIn(code)
      .map(_.group(1))
      .filterNot(own.contains)
      .flatMap(n => otherFlows.get(n).orElse(snippets.map(_.code).find(flowNames(_).contains(n))))
      .toList
      .headOption

  /** The text of an example, in a flow if it is only a stage */
  def codeOf(s: DocSnippet): String =
    if s.code.startsWith("stage ") then
      s"""flow fragment = {
         |  stage entry = from users
         |  stage send = from users
         |${s.code}
         |}""".stripMargin
    else
      s.code

  /** The example after the definitions of the flows that it only names */
  def withContext(code: String): String = contextOf(code).map(_ + "\n\n").getOrElse("") + code

  /** Values of the flow's parameters that have no default */
  def argumentsOf(f: FlowDef): List[FunctionArg] = f
    .params
    .filter(_.defaultValue.isEmpty)
    .map(p => FunctionArg(Some(Name.termName(p.name.name)), arguments(p.name.name), span = NoSpan))

  /** Delivery targets that the examples name and no CLI has */
  val sinks: List[ActivationSink] = List("email", "sms", "welcome").map { target =>
    new ActivationSink:
      override def name: String                               = target
      override def activate(request: ActivationRequest): Unit = ()
  }

end FlowDocCases
