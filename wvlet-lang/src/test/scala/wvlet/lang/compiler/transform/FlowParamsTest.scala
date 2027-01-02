package wvlet.lang.compiler.transform

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.expr.SingleQuoteString
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.FlowRoute
import wvlet.lang.model.plan.RunFlow
import wvlet.lang.model.plan.TableRef
import wvlet.uni.test.UniTest

class FlowParamsTest extends UniTest:

  private def parseFlow(wv: String): FlowDef =
    val plan                  = ParserPhase.parseOnly(CompilationUnit.fromWvletString(wv))
    var flow: Option[FlowDef] = None
    plan.traverse { case f: FlowDef =>
      if flow.isEmpty then
        flow = Some(f)
    }
    flow.getOrElse(fail("No FlowDef found"))

  private def parseRunFlow(wv: String): RunFlow =
    val plan                 = ParserPhase.parseOnly(CompilationUnit.fromWvletString(wv))
    var run: Option[RunFlow] = None
    plan.traverse { case q: wvlet.lang.model.plan.Query =>
      q.child match
        case r: RunFlow =>
          run = Some(r)
        case _ =>
    }
    run.getOrElse(fail("No RunFlow found"))

  private val flow = parseFlow("""flow F(segment: string, min_id: int = 1) = {
      |  stage src = from users | where name = segment and id >= min_id
      |}""".stripMargin)

  test("bind named arguments and apply defaults") {
    val bindings = FlowParams.bind(flow, parseRunFlow("run flow F(segment = 'a')").args)
    bindings.keySet shouldBe Set("segment", "min_id")
    bindings("segment").asInstanceOf[SingleQuoteString].unquotedValue shouldBe "a"
  }

  test("bind positional arguments in declaration order") {
    val bindings = FlowParams.bind(flow, parseRunFlow("run flow F('a', 5)").args)
    bindings("segment").asInstanceOf[SingleQuoteString].unquotedValue shouldBe "a"
  }

  test("reject a duplicate named argument") {
    val e = intercept[WvletLangException] {
      FlowParams.bind(flow, parseRunFlow("run flow F(segment = 'a', segment = 'b')").args)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "Duplicate"
  }

  test("reject a positional argument after a named argument") {
    val e = intercept[WvletLangException] {
      FlowParams.bind(flow, parseRunFlow("run flow F(segment = 'a', 5)").args)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "Positional argument"
  }

  test("check the elements of an array argument") {
    val f = parseFlow("""flow F(q: array[double]) = {
        |  stage src = from docs | apply nearest(embedding, q, 10)
        |}""".stripMargin)
    def bind(arg: String) = FlowParams.bind(f, parseRunFlow(s"run flow F(${arg})").args)
    Seq("[0.1, -2, null]", "[]", "null", "'[0.1]'").foreach(bind(_).keySet shouldBe Set("q"))
    Seq("1", "true", "[0.1, 'a']").foreach { arg =>
      val e = intercept[WvletLangException](bind(arg))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "array"
    }
  }

  test("reject too many arguments") {
    val e = intercept[WvletLangException] {
      FlowParams.bind(flow, parseRunFlow("run flow F('a', 5, 'extra')").args)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "Too many arguments"
  }

  test("substitute parameter references but never table references") {
    // The parameter shares its name with the source table: the filter reference is
    // substituted while the `from` clause keeps referencing the table
    val f = parseFlow("""flow G(users: string) = {
        |  stage src = from users | where name = users
        |}""".stripMargin)
    val bound = FlowParams.substitute(
      f,
      FlowParams.bind(f, parseRunFlow("run flow G(users = 'a')").args)
    )
    val body               = bound.stages.head.body.get
    var tableNames         = List.empty[String]
    var substitutedLiteral = false
    body.traverse { case t: TableRef =>
      tableNames = tableNames :+ t.name.fullName
    }
    body.traverseExpressions { case s: SingleQuoteString =>
      substitutedLiteral = true
    }
    tableNames shouldBe List("users")
    substitutedLiteral shouldBe true
  }

  test("keep the names of lambda parameters, functions, and relations") {
    def names(param: String, body: String): List[String] =
      val f     = parseFlow(s"flow G(${param}: int) = {\n  stage src = ${body}\n}")
      val bound = FlowParams(f, parseRunFlow("run flow G(5)").args)
      val kept  = List.newBuilder[String]
      bound
        .stages
        .head
        .body
        .get
        .traverseExpressions {
          case i: Identifier if i.leafName == param =>
            kept += i.leafName
          case l: LongLiteral =>
            kept += l.value.toString
        }
      kept.result().sorted
    names("x", "from t | select xs.transform(x -> x + 1) + x as ys") shouldBe List("1", "5", "x")
    names("x", "from t | select xs.transform(y -> y + x) as ys") shouldBe List("5")
    names("date", "from t | select date(ts) as d | where d > date") shouldBe List("5", "date")
    names("segment", "from s as segment | where segment.id = segment") shouldBe
      List("5", "segment", "segment")

    val f     = parseFlow("flow G(a: int) = { stage s = from a | route { case a.id = a -> b } }")
    val bound = FlowParams(f, parseRunFlow("run flow G(5)").args)
    bound
      .stages
      .head
      .body
      .get
      .traverse { case r: FlowRoute =>
        r.cases.flatMap(_.condition).map(_.toString.contains("UnquotedIdentifier(a")) shouldBe
          List(true)
      }
  }

  test("preserve select aliases and qualified member names that match a parameter") {
    val f = parseFlow("""flow H(seg: string) = {
        |  stage a = from t | where t.seg = seg | select seg = id
        |}""".stripMargin)
    val bound = FlowParams.substitute(
      f,
      FlowParams.bind(f, parseRunFlow("run flow H(seg = 'x')").args)
    )
    val printed = wvlet.lang.compiler.codegen.WvletGenerator().print(bound)
    // The qualified member (t.seg) and the output alias (seg = id) keep their names;
    // only the bare comparison value is substituted
    printed shouldContain "t.seg = 'x'"
    printed shouldContain "id as seg"
  }

  test("substitute inside subquery expressions while keeping subquery table names") {
    val f = parseFlow("""flow S(seg: string) = {
        |  stage a = from t | where exists { from seg | where name = seg }
        |}""".stripMargin)
    val bound = FlowParams.substitute(
      f,
      FlowParams.bind(f, parseRunFlow("run flow S(seg = 'x')").args)
    )
    val printed = wvlet.lang.compiler.codegen.WvletGenerator().print(bound)
    printed shouldContain "from seg"
    printed shouldContain "name = 'x'"
  }

  test("preserve relation aliases that match a parameter") {
    val f = parseFlow("""flow A(t: string) = {
        |  stage a = from [[1]] as t(id) | where id = t
        |}""".stripMargin)
    val bound = FlowParams.substitute(
      f,
      FlowParams.bind(f, parseRunFlow("run flow A(t = 'x')").args)
    )
    val printed = wvlet.lang.compiler.codegen.WvletGenerator().print(bound)
    printed shouldContain "as t( id )"
    printed shouldContain "id = 'x'"
  }

end FlowParamsTest
