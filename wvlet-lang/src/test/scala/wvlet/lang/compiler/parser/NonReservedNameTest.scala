package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.expr.Cast
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.expr.WindowApply
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/** Keywords that aren't reserved are names without backquotes, wherever a name is read */
class NonReservedNameTest extends UniTest:

  private def statementOf(text: String): LogicalPlan =
    ParserPhase.parseOnly(CompilationUnit.fromWvletString(text)) match
      case p: PackageDef =>
        p.statements.size shouldBe 1
        p.statements.head
      case other =>
        fail(s"Unexpected plan: ${other}")

  private def bodyOf(text: String): LogicalPlan =
    statementOf(text) match
      case q: Query =>
        q.body
      case other =>
        other

  for w <- WvletToken.nonReservedKeywords.map(_.str).toList.sorted do
    test(s"read ${w} as a name") {
      for text <- List(
          s"from ${w}",
          s"from t join ${w} on t.id = ${w}.id",
          s"from m(a: 1, ${w}: 2)",
          s"from m(${w} => 2)",
          s"table t = {\n  a: int\n  ${w}: long\n}",
          s"select {${w}: 1, b: 2}",
          s"from t exclude ${w}",
          s"from t exclude a, ${w}",
          s"from t shift a, ${w}",
          s"from t pivot on a, ${w}",
          s"from t shift ${w}",
          s"from t rename ${w} as n, ${w} as m",
          s"rename table ${w} to c"
        )
      do
        statementOf(text)
    }

  test("keep the names of arguments") {
    bodyOf("from m(end: 1, count => 2)") shouldMatch { case f: TableFunctionCall =>
      f.args.map(_.name.map(_.name)) shouldBe List(Some("end"), Some("count"))
    }
  }

  test("name a column or an argument with such a word") {
    for w <- List("count", "end", "stage") do
      bodyOf(s"from t select ${w} = a.sum, b") shouldMatch { case p: Project =>
        p.selectItems.map(_.fullName) shouldBe List(w, "b")
      }
      bodyOf(s"from daily(start = 1, ${w} = 2)") shouldMatch { case f: TableFunctionCall =>
        f.args.map(_.name.map(_.name)) shouldBe List(Some("start"), Some(w))
      }
      bodyOf(s"from t select f(${w} = 1) as x") shouldMatch { case p: Project =>
        p.collectExpressions { case f: FunctionArg =>
            f.paramName.exists(_.name == w)
          }
          .size shouldBe 1
      }
  }

  test("take to and from as names of the arguments of call and activate") {
    for text <- List(
        "call mail.send(to: 'x', from: 'y')",
        "from t | activate('email', to: 'x', from: 'y')"
      )
    do
      val args =
        bodyOf(text) match
          case c: CallTool =>
            c.args
          case a: FlowActivate =>
            a.params
              .collect { case f: FunctionArg =>
                f
              }
          case other =>
            fail(s"Unexpected plan: ${other}")
      args.map(_.name.map(_.name)) shouldBe List(Some("to"), Some("from"))
    // These start a typed literal
    bodyOf("call f(null: string)") shouldMatch { case c: CallTool =>
      c.args.map(_.name) shouldBe List(None)
    }
  }

  test("tell a column from the operator after a list") {
    bodyOf("from t exclude a, count") shouldMatch { case e: ExcludeColumnsFromRelation =>
      e.columnNames.map(_.leafName) shouldBe List("a", "count")
    }
    bodyOf("from t exclude a,\ncount") shouldMatch { case e: ExcludeColumnsFromRelation =>
      e.columnNames.map(_.leafName) shouldBe List("a", "count")
    }
    bodyOf("from t shift a, count") shouldMatch { case s: ShiftColumns =>
      s.shiftItems.map(_.leafName) shouldBe List("a", "count")
    }
    bodyOf("from t pivot on a, count") shouldMatch { case p: Pivot =>
      p.pivotKeys.map(_.name.fullName) shouldBe List("a", "count")
    }
    for op <- List("exclude", "shift", "pivot on") do
      bodyOf(s"from t ${op} a\ncount") shouldMatch { case _: Count =>
      }
      bodyOf(s"from t ${op} a,\n| count") shouldMatch { case _: Count =>
      }
  }

  test("go on after a window without an argument list") {
    bodyOf("from t select x.sum over (partition by k)::int as s") shouldMatch {
      case Project(_, List(c), _) =>
        c.children.head shouldMatch { case Cast(_: WindowApply, _, _, _) =>
        }
    }
  }

end NonReservedNameTest
