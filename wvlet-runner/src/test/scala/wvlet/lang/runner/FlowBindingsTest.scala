package wvlet.lang.runner

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.transform.FlowParams
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.RunFlow
import wvlet.uni.test.UniTest

/** The text of flow arguments in run records, which other processes read */
class FlowBindingsTest extends UniTest:

  private def flowOf(wv: String): (FlowDef, List[FunctionArg]) =
    var flow: Option[FlowDef]   = None
    var args: List[FunctionArg] = Nil
    ParserPhase
      .parseOnly(CompilationUnit.fromWvletString(wv), isContextUnit = false)
      .traverse {
        case f: FlowDef =>
          flow = Some(f)
        case r: RunFlow =>
          args = r.args
      }
    (flow.get, args)

  private def rendered(flow: FlowDef, args: List[FunctionArg]): Map[String, String] = FlowBindings
    .renderBindings(FlowParams.bind(flow, args))

  /** The recorded text of a value, after checking that it reads back as the same value */
  private def recorded(tpe: String, value: String): String =
    val body         = "= { stage s = from [[1]] as t(id) }"
    val (flow, args) = flowOf(s"flow f(x: ${tpe}) ${body}\nrun flow f(x: ${value})")
    val text         = rendered(flow, args)
    rendered(flow, FlowBindings.argsOf(flow, text, "r1")) shouldBe text
    // A default is recorded like an argument
    val (other, _) = flowOf(s"flow f(x: ${tpe} = ${value}) ${body}")
    rendered(other, Nil) shouldBe text
    text("x")

  test("should record values as they are written") {
    for (tpe, value) <- Seq(
        "int"           -> "-5",
        "int"           -> "+5",
        "int"           -> "5",
        "double"        -> "-1.5",
        "double"        -> "-1e10",
        "array[int]"    -> "[-1, 2]",
        "int"           -> "-1 + 2 * 3",
        "int"           -> "(1 + 2) * 3",
        "string"        -> "'a'",
        "string"        -> "'it''s'",
        "string"        -> "'a\\b'",
        "string"        -> "null",
        "boolean"       -> "true",
        "date"          -> "'2026-01-01'::date",
        "date"          -> "'2026-01-01':date",
        "timestamp"     -> "'2026-01-01 00:00:00':timestamp",
        "decimal[10,2]" -> "'1.50':decimal[10,2]",
        "array[date]"   -> "['2026-01-01'::date]",
        "string"        -> "upper('a')",
        "boolean"       -> "1 > 0",
        "boolean"       -> "not true",
        "boolean"       -> "1 > 0 and 2 > 1",
        "int"           -> "[1, 2][1]",
        // The type isn't written for one engine, and the text stays a literal of its own, which
        // StatementSecrets reads
        "int"        -> "try_cast('x' as int)",
        "array[int]" -> "try_cast('x' as array[int])",
        "any"        -> "try_cast('x' as `map`[string,int])"
      )
    do
      recorded(tpe, value) shouldBe value
  }

  test("should read back values that are written in other words") {
    recorded("date", "cast('2026-01-01' as date)") shouldBe "'2026-01-01'::date"
    for value <- Seq(
        "if 1 > 0 then 1 else 2",
        "case when 1 > 0 then 1 else 2",
        "{a: 1, b: 'x'}",
        "map {a: 1}",
        "\"\"\"two\nlines\"\"\"",
        "s\"a${1 + 1}\"",
        "'1h':duration"
      )
    do
      recorded("any", value)
  }

  test("should record no comments") {
    val (flow, _) = flowOf("""flow f(
        |  -- the port
        |  x: int = -- a default
        |    -1,
        |  y: string = 'a' -- another
        |) = { stage s = from [[1]] as t(id) }""".stripMargin)
    rendered(flow, Nil) shouldBe Map("x" -> "-1", "y" -> "'a'")
  }

  test("should read back the arguments of names that need quotes") {
    val (flow, args) = flowOf("""flow `my flow`(`from`: int, `min id`: int, plain: int) = {
        |  stage s = from [[1]] as t(id)
        |}
        |run flow `my flow`(-1, -2, -3)""".stripMargin)
    val text = rendered(flow, args)
    text shouldBe Map("from" -> "-1", "min id" -> "-2", "plain" -> "-3")
    rendered(flow, FlowBindings.argsOf(flow, text, "r1")) shouldBe text
  }

end FlowBindingsTest
