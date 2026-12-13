package wvlet.lang.oltp.pg

import wvlet.uni.test.UniTest

class PgSqlTest extends UniTest:
  private val catalog = PgCatalog(
    Seq(
      PgTable(
        "accounts",
        Seq(
          PgColumn("id", PgType.Int8),
          PgColumn("email", PgType.Text),
          PgColumn("balance", PgType.Int8)
        ),
        primaryKey = Seq("id"),
        indexes = Seq("email")
      )
    )
  )

  private def parse(sql: String): PgStatement = PgSql.parse(sql, catalog)

  private def unsupported(sql: String): PgError =
    val e = intercept[PgError](parse(sql))
    e.state shouldBe SqlState.FeatureNotSupported
    e

  test("should split statements outside quotes and comments") {
    PgSql.split("select 1; select ';' -- ; x\n; /* ; */ select 2;") shouldBe
      Seq("select 1", " select ';' -- ; x\n", " /* ; */ select 2")
    PgSql.split(" ; -- only a comment") shouldBe Nil
    PgSql.split("select 'it''s; fine'") shouldBe Seq("select 'it''s; fine'")
    PgSql.split("select E'a\\';b'; select 2") shouldBe Seq("select E'a\\';b'", " select 2")
  }

  test("should read transaction control without the SQL parser") {
    parse("BEGIN") shouldBe PgStatement.Begin
    parse("begin transaction isolation level serializable") shouldBe PgStatement.Begin
    parse("START TRANSACTION") shouldBe PgStatement.Begin
    parse("commit work") shouldBe PgStatement.Commit
    parse("END") shouldBe PgStatement.Commit
    parse("ROLLBACK") shouldBe PgStatement.Rollback
    parse("SET extra_float_digits = 3") shouldBe PgStatement.SetParam("SET")
    parse("show transaction isolation level") shouldBe
      PgStatement.Show("transaction isolation level")
    unsupported("rollback to savepoint s1")
  }

  test("should map lookups and writes by a key of several columns") {
    val stock = PgCatalog(
      Seq(
        PgTable(
          "stock",
          Seq(
            PgColumn("w_id", PgType.Int4),
            PgColumn("i_id", PgType.Int8),
            PgColumn("qty", PgType.Int4)
          ),
          primaryKey = Seq("w_id", "i_id")
        )
      )
    )
    def p(sql: String) = PgSql.parse(sql, stock)
    p("select qty from stock where i_id = $2 and w_id = $1") shouldMatch {
      case PgStatement.Select(
            Some(_),
            _,
            PgWhere.Key(Seq(PgExpr.Param(0), PgExpr.Param(1))),
            None
          ) =>
    }
    p("update stock set qty = qty - 1 where (w_id = 1 and i_id = 2)") shouldMatch {
      case PgStatement.Update(_, Seq((2, _)), Seq(_, _)) =>
    }
    p("delete from stock where w_id = 1 and i_id = 2") shouldMatch {
      case PgStatement.Delete(_, Seq(_, _)) =>
    }
    p("select qty from stock where w_id = $1 and i_id = $2").paramTypes(2) shouldBe
      IndexedSeq(Some(PgType.Int4), Some(PgType.Int8))
    def rejected(sql: String) =
      intercept[PgError](p(sql)).state shouldBe SqlState.FeatureNotSupported
    rejected("select qty from stock where w_id = 1")
    rejected("select qty from stock where w_id = 1 and w_id = 2")
    rejected("update stock set w_id = 2 where w_id = 1 and i_id = 2")
    rejected("delete from stock where w_id = 1")
  }

  test("should map point and index lookups") {
    parse("select * from accounts where id = $1") shouldMatch {
      case PgStatement.Select(Some(_), items, PgWhere.Key(Seq(PgExpr.Param(0))), None) =>
        items.map(_._1) shouldBe Seq("id", "email", "balance")
    }
    parse("SELECT balance AS b FROM Accounts WHERE 'x' = email LIMIT 5") shouldMatch {
      case PgStatement.Select(
            _,
            Seq(("b", PgType.Int8, PgExpr.Col(2))),
            PgWhere.Index(1, _),
            Some(5)
          ) =>
    }
    parse("select * from accounts") shouldMatch {
      case PgStatement.Select(_, _, PgWhere.All, None) =>
    }
    parse("select 1, 'a' as s") shouldMatch {
      case PgStatement.Select(
            None,
            Seq(("?column?", PgType.Int4, _), ("s", PgType.Text, _)),
            _,
            _
          ) =>
    }
  }

  test("should map writes by key") {
    parse("insert into accounts (id, balance) values (1, 10), ($1, $2)") shouldMatch {
      case PgStatement.Insert(_, rows) =>
        rows.size shouldBe 2
        rows(0)(1) shouldBe PgExpr.Lit(null)
    }
    parse("update accounts set balance = balance + $1 where id = $2") shouldMatch {
      case u: PgStatement.Update =>
        u.paramCount shouldBe 2
    }
    parse("delete from accounts where id = 3") shouldMatch { case _: PgStatement.Delete =>
    }
  }

  test("should report what isn't supported") {
    unsupported("select * from accounts where balance = 3").getMessage shouldContain
      "primary key (id)"
    unsupported("select * from accounts where id > 3")
    unsupported("update accounts set balance = 0")
    unsupported("update accounts set id = 2 where id = 1")
    unsupported("delete from accounts")
    unsupported("select count(*) from accounts")
    unsupported("create table t (a int)")
    intercept[PgError](parse("select * from nope")).state shouldBe SqlState.UndefinedTable
    intercept[PgError](parse("select nope from accounts")).state shouldBe SqlState.UndefinedColumn
    intercept[PgError](parse("selec 1")).state shouldBe SqlState.SyntaxError
    intercept[PgError](parse("insert into accounts (id, id) values (1, 2)")).state shouldBe
      SqlState.DuplicateColumn
  }

  test("should raise division by zero and overflow as PostgreSQL does") {
    for (op, b) <- Seq(('/', 0L), ('%', 0L), ('/', 0.0), ('%', 0.0)) do
      intercept[PgError](PgExpr.arith(op, 5L, b)).state shouldBe SqlState.DivisionByZero
    intercept[PgError](PgExpr.arith('/', Long.MinValue, -1L)).state shouldBe
      SqlState.NumericValueOutOfRange
    PgExpr.arith('+', "2", 3L) shouldBe 5L
    PgExpr.arith('*', 1.5, 2L) shouldBe 3.0
  }

end PgSqlTest
