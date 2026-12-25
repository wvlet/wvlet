package wvlet.lang.oltp.table

import wvlet.lang.oltp.Isolation
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

class TableDdlTest extends UniTest:
  private def state(ddl: String): SqlState = intercept[TableError](TableDdl.parse(ddl)).state

  test("should read tables and indexes from PostgreSQL DDL") {
    val tables = TableDdl.parse("""-- pgbench's accounts
        |create table if not exists pgbench_accounts (
        |  aid bigint not null primary key,
        |  bid integer,
        |  abalance int null,
        |  rate double precision,
        |  filler varchar(84)
        |);
        |create table "Fl""ags" (on_ boolean, id int8, primary key (id));
        |create index accounts_bid on pgbench_accounts (bid);
        |create index if not exists on pgbench_accounts (bid);
        |create index on "Fl""ags" (on_);
        |""".stripMargin)
    tables shouldBe
      Seq(
        OltpTable(
          "pgbench_accounts",
          Seq(
            OltpColumn("aid", ColumnType.Int8),
            OltpColumn("bid", ColumnType.Int4),
            OltpColumn("abalance", ColumnType.Int4),
            OltpColumn("rate", ColumnType.Float8),
            OltpColumn("filler", ColumnType.Text)
          ),
          Seq("aid"),
          Seq("bid")
        ),
        OltpTable(
          "Fl\"ags",
          Seq(OltpColumn("on_", ColumnType.Bool), OltpColumn("id", ColumnType.Int8)),
          Seq("id"),
          Seq("on_")
        )
      )
  }

  test("should read a primary key over several columns") {
    TableDdl.parse(
      "create table stock (w_id int, i_id bigint, qty int, primary key (w_id, i_id)); " +
        "create index on stock (qty)"
    ) shouldBe
      Seq(
        OltpTable(
          "stock",
          Seq(
            OltpColumn("w_id", ColumnType.Int4),
            OltpColumn("i_id", ColumnType.Int8),
            OltpColumn("qty", ColumnType.Int4)
          ),
          Seq("w_id", "i_id"),
          Seq("qty")
        )
      )
  }

  test("should reject DDL outside the supported subset") {
    state("create table t (id bigint)") shouldBe SqlState.FeatureNotSupported
    state("create table t (id bigint primary key, at timestamp)") shouldBe
      SqlState.FeatureNotSupported
    state("create table t (a int, b int, primary key (a, c))") shouldBe SqlState.UndefinedColumn
    state("create table t (a int, b int, primary key (a, A))") shouldBe SqlState.DuplicateColumn
    state(
      "create table t (a int, b int, c int, primary key (a, b)); create index on t (b)"
    ) shouldBe SqlState.FeatureNotSupported
    state("create table t (a int primary key, b int); create index on t (a, b)") shouldBe
      SqlState.FeatureNotSupported
    state("create unique index on t (a)") shouldBe SqlState.FeatureNotSupported
    state("create view v as select 1") shouldBe SqlState.FeatureNotSupported
    state("create index on t (a)") shouldBe SqlState.UndefinedTable
    state("create table t (id int primary key); create index on t (b)") shouldBe
      SqlState.UndefinedColumn
    state("create table t (id int primary key); create index on t (id)") shouldBe
      SqlState.FeatureNotSupported
    state("create table t (id int primary key, b int default 0)") shouldBe
      SqlState.FeatureNotSupported
    state("create table other.t (id int primary key)") shouldBe SqlState.FeatureNotSupported
    state("create table t (id int primary key, b int primary key)") shouldBe SqlState.SyntaxError
    state("create table t (id int primary key); create table T (id int primary key)") shouldBe
      SqlState.SyntaxError
    state("create table t (id int primary key") shouldBe SqlState.SyntaxError
  }

  test("should split statements outside quotes and comments") {
    TableDdl.split("select 1; select ';' -- ; x\n; /* ; */ select 2;") shouldBe
      Seq("select 1", " select ';' -- ; x\n", " /* ; */ select 2")
    TableDdl.split(" ; -- only a comment") shouldBe Nil
    TableDdl.split("select 'it''s; fine'") shouldBe Seq("select 'it''s; fine'")
    TableDdl.split("select E'a\\';b'; select 2") shouldBe Seq("select E'a\\';b'", " select 2")
  }

end TableDdlTest
