package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.model.DataType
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

  private def sql(db: DBType, query: String): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = db)
  ).print(parse(query))

  private def notImplemented(f: => Any): Unit =
    intercept[WvletLangException](f).statusCode shouldBe StatusCode.NOT_IMPLEMENTED

  private def firstExpr[A](sql: String)(pf: PartialFunction[Expression, A]): A =
    val found = List.newBuilder[A]
    statement(sql).traverseExpressions {
      case e if pf.isDefinedAt(e) =>
        found += pf(e)
    }
    found.result().headOption.getOrElse(fail(s"No matching expression in ${sql}"))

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

  test("should keep the table and column comments of CREATE TABLE") {
    statement("create table t (x int comment 'c1') comment 'it''s t'") shouldMatch {
      case c: CreateTable =>
        c.comment shouldBe Some("it's t")
        c.tableElems shouldMatch { case List(cd: ColumnDef) =>
          cd.comment shouldBe Some("c1")
        }
    }
    val q = "create table t (x int) comment 'tc'"
    sql(DBType.Trino, q) shouldContain "comment 'tc'"
    sql(DBType.Snowflake, q) shouldContain "comment = 'tc'"
    sql(DBType.DuckDB, q) shouldContain "comment on table t is 'tc'"
    notImplemented(WvletGenerator().print(parse(q)))
  }

  test("should keep the table comment of CREATE TABLE AS") {
    statement("create table t comment 'tc' with (format = 'ORC') as select 1 as x") shouldMatch {
      case c: CreateTableAs =>
        c.comment shouldBe Some("tc")
        c.properties.size shouldBe 1
    }
    val q = "create or replace table t comment 'tc' as select 1 as x"
    sql(DBType.Trino, q) shouldContain "t comment 'tc' as"
    sql(DBType.DuckDB, q) shouldContain "comment on table t is 'tc'"
    notImplemented(WvletGenerator().print(parse(q)))
  }

  test("should name the columns of CREATE TABLE AS") {
    statement("create table t (a, b) as select 1, 2") shouldMatch { case c: CreateTableAs =>
      c.child shouldMatch { case a: AliasedRelation =>
        a.columnNames.map(_.map(_.name.name)) shouldBe Some(List("a", "b"))
      }
    }
    sql(DBType.DuckDB, "create table t (a, b) as select 1, 2") shouldContain "as t(a, b)"
  }

  test("should reject typed columns before AS in CREATE TABLE AS") {
    intercept[WvletLangException](parse("create table t (a int) as select 1")).statusCode shouldBe
      StatusCode.SYNTAX_ERROR
    intercept[WvletLangException](parse("create table t (a, b int) as select 1, 2"))
      .statusCode shouldBe StatusCode.SYNTAX_ERROR
  }

  test("should read a parenthesized GROUP BY key list as its keys") {
    queryOf("select a, b, count(*) from t group by (a, b), c") shouldMatch { case p: Project =>
      p.child shouldMatch { case g: GroupBy =>
        g.groupingKeys.map(_.child.toString).size shouldBe 3
      }
    }
    queryOf("select count(*) from t group by (a + b) * 2") shouldMatch { case p: Project =>
      p.child shouldMatch { case g: GroupBy =>
        g.groupingKeys shouldMatch { case List(k) =>
          k.child shouldMatch { case _: ArithmeticBinaryExpr =>
          }
        }
      }
    }
  }

  test("should read GROUP BY DISTINCT") {
    def groupBy(q: String): GroupBy =
      queryOf(q) match
        case p: Project =>
          p.child.asInstanceOf[GroupBy]
        case other =>
          fail(s"Unexpected plan: ${other}")
    // No grouping sets: the same as GROUP BY
    groupBy("select a, count(*) from t group by distinct (a, b)").distinct shouldBe false
    val q = "select a, count(*) from t group by distinct a, rollup (b)"
    groupBy(q).distinct shouldBe true
    sql(DBType.Trino, q) shouldContain "group by distinct"
    notImplemented(sql(DBType.DuckDB, q))
    notImplemented(WvletGenerator().print(parse(q)))
  }

  test("should drop JSON_VALUE and JSON_QUERY clauses that restate the defaults") {
    firstExpr(
      "select json_value(j format json, 'lax $.a' returning varchar null on error) from t"
    ) { case f: FunctionApply =>
      f.args.size
    } shouldBe 2
    firstExpr(
      "select json_query(j format json, 'lax $.a' without array wrapper keep quotes null on empty) from t"
    ) { case f: FunctionApply =>
      f.args.size
    } shouldBe 2
  }

  test("should keep JSON_VALUE and JSON_QUERY clauses that change the result") {
    val q =
      "select json_query(j format json, 'lax $.a' with array wrapper omit quotes on scalar string " +
        "default 'x' on error) from t"
    firstExpr(q) { case j: JsonPathFunction =>
      j
    } shouldMatch { case j: JsonPathFunction =>
      j.isQuery shouldBe true
      j.wrapper shouldBe JsonWrapper.With
      j.omitQuotes shouldBe true
      j.onError shouldBe JsonBehavior.Default
    }
    sql(DBType.Trino, q) shouldContain
      "json_query(j, 'lax $.a' with array wrapper omit quotes default 'x' on error)"
    notImplemented(sql(DBType.DuckDB, q))
    notImplemented(WvletGenerator().print(parse(q)))
    firstExpr("select json_value(j, 'lax $.a' error on empty) from t") { case j: JsonPathFunction =>
      j.onEmpty
    } shouldBe JsonBehavior.Error
  }

  test("should read LISTAGG with WITHIN GROUP and ON OVERFLOW") {
    val q = "select listagg(v, ',' on overflow error) within group (order by v) from t"
    sql(DBType.Trino, q) shouldContain "listagg(v, ',') within group (order by v)"
    sql(DBType.DuckDB, q) shouldContain "listagg(v, ',' order by v)"
    notImplemented(WvletGenerator().print(parse(q)))

    val truncate =
      "select listagg(v, ',' on overflow truncate '..' without count) within group (order by v) " +
        "from t"
    firstExpr(truncate) { case l: ListAggOverflowTruncate =>
      l.withCount
    } shouldBe false
    sql(DBType.Trino, truncate) shouldContain "',' on overflow truncate '..' without count"
    notImplemented(sql(DBType.DuckDB, truncate))
  }

  test("should read WITHIN GROUP only for LISTAGG") {
    // Its ordered value is the first argument, unlike percentile_cont(0.5) within group (...)
    intercept[WvletLangException](
      parse("select percentile_cont(0.5) within group (order by x) from t")
    ).statusCode shouldBe StatusCode.SYNTAX_ERROR
  }

  test("should read SHOW GRANTS ON TABLE and the LIKE of SHOW COLUMNS and SHOW FUNCTIONS") {
    statement("show grants on table s1.t") shouldMatch { case s: Show =>
      s.showType shouldBe ShowType.grants
      s.inExpr.fullName shouldBe "s1.t"
    }
    sql(DBType.Trino, "show columns from t like 'a%'") shouldContain "column_name like 'a%'"
    sql(DBType.Trino, "show columns from s.t") shouldContain "table_schema = 's'"
    val wv = WvletGenerator().print(parse("show columns from t like 'a%'"))
    wv shouldContain "where column_name like 'a%'"
    WvletParser(CompilationUnit.fromWvletString(wv)).parse()
    sql(DBType.Trino, "show catalogs") shouldContain "from system.metadata.catalogs"
    sql(DBType.Snowflake, "show catalogs") shouldContain "from information_schema.schemata"
    sql(DBType.Trino, "show functions like 'a%'") shouldContain "show functions like 'a%'"
    sql(DBType.DuckDB, "show functions like 'a%'") shouldContain "function_name like 'a%'"
  }

  test("should read decimal(p) with scale 0") {
    firstExpr("select cast(x as decimal(10)) from t") { case c: Cast =>
      c.castType
    } shouldBe DataType.DecimalType(DataType.IntConstant(10), DataType.IntConstant(0))
  }

  test("should read Trino's EXTRACT field abbreviations") {
    firstExpr("select extract(dow from d) from t") { case e: Extract =>
      e.interval
    } shouldBe IntervalField.DayOfWeekFromSunday
    firstExpr("select extract(day_of_week from d) from t") { case e: Extract =>
      e.interval
    } shouldBe IntervalField.DayOfWeek
    firstExpr("select extract(day_of_month from d) from t") { case e: Extract =>
      e.interval
    } shouldBe IntervalField.Day
  }

  test("should count the days of a week from Sunday for dow and from Monday for day_of_week") {
    def fields(db: DBType): Seq[String] = Seq("dow", "day_of_week").map(f =>
      sql(db, s"select extract(${f} from d) as x from t").linesIterator.mkString(" ")
    )
    val expected = Seq(
      DBType.DuckDB    -> Seq("extract (DOW from d)", "extract (ISODOW from d)"),
      DBType.Trino     -> Seq("mod(day_of_week(d), 7)", "extract (DAY_OF_WEEK from d)"),
      DBType.Snowflake -> Seq("mod(dayofweekiso(d), 7)", "dayofweekiso(d)"),
      DBType.Hive      -> Seq("(dayofweek(d) - 1)", "(mod(dayofweek(d) + 5, 7) + 1)")
    )
    for (db, texts) <- expected do
      fields(db).zip(texts).foreach((text, part) => text shouldContain part)
    notImplemented(fields(DBType.MySQL))
  }

  test("should print the day of the week by the names of the standard library") {
    val wv = WvletGenerator().print(
      parse("select extract(dow from d) as a, extract(day_of_week from d) as b from t")
    )
    wv shouldContain "d.extract('dow')"
    wv shouldContain "d.extract('isodow')"
  }

  test("should read dow after an interval as an alias") {
    sql(DBType.DuckDB, "select interval '1 day' dow from t") shouldContain "as dow"
  }

end SqlTrinoStatementsTest
