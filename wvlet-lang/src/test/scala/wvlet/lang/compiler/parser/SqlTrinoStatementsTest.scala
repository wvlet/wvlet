package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

class SqlTrinoStatementsTest extends UniTest:
  private def parse(sql: String): LogicalPlan = SqlParser(CompilationUnit.fromSqlString(sql))
    .parse()

  private def statement(sql: String): LogicalPlan =
    parse(sql) match
      case PackageDef(_, List(stmt), _, _) =>
        stmt
      case other =>
        fail(s"Unexpected plan: ${other}")

  private def queryOf(sql: String): Relation =
    statement(sql) match
      case q: Query =>
        q.child
      case other =>
        fail(s"Unexpected plan: ${other}")

  private def windowFrame(sql: String): WindowFrame =
    val frames = List.newBuilder[WindowFrame]
    statement(sql).traverseExpressions { case f: WindowFrame =>
      frames += f
    }
    frames.result() match
      case List(f) =>
        f
      case other =>
        fail(s"Expected one window frame: ${other}")

  test("should create an empty table for CTAS WITH NO DATA") {
    statement("create table t2 as select x from t with no data") shouldMatch {
      case c: CreateTableAs =>
        c.child shouldMatch { case l: Limit =>
          l.limit.value shouldBe 0L
        }
    }
    statement("create table t2 as (select x from t) with no data") shouldMatch {
      case c: CreateTableAs =>
        c.child shouldMatch { case l: Limit =>
          l.limit.value shouldBe 0L
        }
    }
  }

  test("should read WITH NO DATA after a CTAS query without FROM") {
    statement("create table t2 as select 1 as x with no data") shouldMatch {
      case c: CreateTableAs =>
        c.child shouldMatch { case l: Limit =>
          l.limit.value shouldBe 0L
        }
    }
  }

  test("should reject WITH NO DATA outside CREATE TABLE AS") {
    intercept[WvletLangException](parse("select 1 as x with no data")).statusCode shouldBe
      StatusCode.SYNTAX_ERROR
  }

  test("should read a set operation over parenthesized subqueries in IN and FROM") {
    Seq(
      "select * from t where x in ((select x from u) union (select x from v))",
      "delete from t where x in ((select x from u) except (select x from v))",
      "select * from ((select x from u) union all (select x from v)) a"
    ).foreach { sql =>
      statement(sql)
        .collectAllNodes
        .exists {
          case _: Union | _: Except =>
            true
          case _ =>
            false
        } shouldBe true
    }
  }

  test("should keep the query of CTAS WITH DATA") {
    statement("create table t2 as select x from t with data") shouldMatch { case c: CreateTableAs =>
      c.child shouldMatch { case _: Project =>
      }
    }
  }

  test("should read RESTRICT and CASCADE of DROP SCHEMA") {
    statement("drop schema if exists s1 restrict") shouldMatch { case d: DropSchema =>
      d.ifExists shouldBe true
      d.cascade shouldBe false
    }
    statement("drop schema s1 cascade") shouldMatch { case d: DropSchema =>
      d.cascade shouldBe true
    }
  }

  test("should insert every branch of a set operation over parenthesized queries") {
    Seq(
      "insert into t (select 1) union all (select 2)",
      "insert into t ((select 1) union all (select 2))",
      "insert into t ((select 1)) union all (select 2)"
    ).foreach { sql =>
      statement(sql) shouldMatch { case i: InsertInto =>
        i.columns shouldBe Nil
        i.child shouldMatch { case _: Union =>
        }
      }
    }
  }

  test("should still read a column list after INSERT INTO") {
    statement("insert into t (a, b) select 1, 2") shouldMatch { case i: InsertInto =>
      i.columns.map(_.leafName) shouldBe List("a", "b")
    }
  }

  test("should read FROM and LIKE of SHOW TABLES and SHOW SCHEMAS") {
    statement("show tables from s1") shouldMatch { case s: Show =>
      s.showType shouldBe ShowType.tables
      s.inExpr.fullName shouldBe "s1"
      s.likePattern shouldBe None
    }
    statement("show tables like 'a%'") shouldMatch { case s: Show =>
      s.likePattern shouldMatch { case Some(l: StringLiteral) =>
        l.unquotedValue shouldBe "a%"
      }
    }
    statement("show tables from \"s1\" like 'a%'") shouldMatch { case s: Show =>
      s.inExpr.fullName shouldBe "s1"
      s.likePattern.nonEmpty shouldBe true
    }
    statement("show schemas from c1") shouldMatch { case s: Show =>
      s.showType shouldBe ShowType.schemas
      s.inExpr.fullName shouldBe "c1"
    }
  }

  test("should keep the LIKE filter of SHOW TABLES in Wvlet") {
    val wv = WvletGenerator().print(parse("show tables from s1 like 'a%'"))
    wv shouldContain "where name like 'a%'"
    WvletParser(CompilationUnit.fromWvletString(wv)).parse()
  }

  test("should reject RANGE frames in Wvlet, which has no syntax for them") {
    val plan = parse(
      "select sum(x) over (order by x range between unbounded preceding and current row) from t"
    )
    intercept[WvletLangException](WvletGenerator().print(plan)).statusCode shouldBe
      StatusCode.NOT_IMPLEMENTED
  }

  test("should read LIMIT ALL as no limit") {
    queryOf("select 1 limit all") shouldMatch { case _: Project =>
    }
    queryOf("select 1 offset 1 limit all") shouldMatch { case _: Offset =>
    }
    queryOf("select * from t limit all offset 1") shouldMatch { case _: Offset =>
    }
  }

  test("should end a frame without BETWEEN at the current row") {
    val f = windowFrame("select min(x) over (order by x rows 1 preceding) from t")
    f.frameType shouldBe FrameType.RowsFrame
    f.start shouldBe FrameBound.Preceding(1)
    f.end shouldBe FrameBound.CurrentRow
  }

  test("should keep RANGE frames") {
    val f = windowFrame(
      "select sum(x) over (order by x range between unbounded preceding and current row) from t"
    )
    f.frameType shouldBe FrameType.RangeFrame
    windowFrame("select sum(x) over (order by x rows unbounded preceding) from t")
      .frameType shouldBe FrameType.RowsFrame
  }

  test("should read a \\u001a character inside a string literal") {
    val l = List.newBuilder[StringLiteral]
    statement("select replace(x, '\u001a', '') from t").traverseExpressions {
      case s: StringLiteral =>
        l += s
    }
    l.result().map(_.unquotedValue) shouldContain "\u001a"
  }

end SqlTrinoStatementsTest
