package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.expr.Cast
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

  test("tell a column from the operator after a list") {
    bodyOf("from t exclude a, stage, b") shouldMatch { case e: ExcludeColumnsFromRelation =>
      e.columnNames.map(_.leafName) shouldBe List("a", "stage", "b")
    }
    bodyOf("from t exclude a, count, b") shouldMatch { case Join(_, _: Count, _, _, _, _) =>
    }
    bodyOf("from t pivot on a\ncount, b") shouldMatch { case Join(_, _: Count, _, _, _, _) =>
    }
    bodyOf("from t exclude a\ncount") shouldMatch { case _: Count =>
    }
    bodyOf("from t exclude a,\ncount") shouldMatch { case _: Count =>
    }
    bodyOf("from t pivot on a\ncount") shouldMatch { case _: Count =>
    }
    bodyOf("from t pivot on stage") shouldMatch { case p: Pivot =>
      p.pivotKeys.map(_.name.fullName) shouldBe List("stage")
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
