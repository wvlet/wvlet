package wvlet.lang.oltp.pg

import wvlet.lang.oltp.Isolation
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

class PgSchemaTest extends UniTest:
  private def state(ddl: String): SqlState = intercept[PgError](PgSchema.parse(ddl)).state

  test("should read tables and indexes from PostgreSQL DDL") {
    val tables = PgSchema.parse("""-- pgbench's accounts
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
        PgTable(
          "pgbench_accounts",
          Seq(
            PgColumn("aid", PgType.Int8),
            PgColumn("bid", PgType.Int4),
            PgColumn("abalance", PgType.Int4),
            PgColumn("rate", PgType.Float8),
            PgColumn("filler", PgType.Text)
          ),
          Seq("aid"),
          Seq("bid")
        ),
        PgTable(
          "Fl\"ags",
          Seq(PgColumn("on_", PgType.Bool), PgColumn("id", PgType.Int8)),
          Seq("id"),
          Seq("on_")
        )
      )
  }

  test("should read a primary key over several columns") {
    PgSchema.parse(
      "create table stock (w_id int, i_id bigint, qty int, primary key (w_id, i_id)); " +
        "create index on stock (qty)"
    ) shouldBe
      Seq(
        PgTable(
          "stock",
          Seq(
            PgColumn("w_id", PgType.Int4),
            PgColumn("i_id", PgType.Int8),
            PgColumn("qty", PgType.Int4)
          ),
          Seq("w_id", "i_id"),
          Seq("qty")
        )
      )
  }

  test("should reject what the front end can't serve") {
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

  test("should build the launcher's config from a schema file and options") {
    val base = IOPath.of("target", "oltp-pg-test")
    FileSystem.createDirectoryIfNotExists(base)
    val file = FileSystem.createTempDirectory("schema", Some(base)).resolve("tables.sql")
    FileSystem.writeString(file, "create table kv (k text primary key, v text);")
    val o = PgServerMain.parse(
      Seq(s"--schema=${file.path}", "--port=0", "--auth=md5", "--user=app")
    )
    val c = PgServerMain.config(o, Map("WVLET_PG_PASSWORD" -> "pw").get)
    c.tables.map(_.name) shouldBe Seq("kv")
    c.port shouldBe 0
    c.auth match
      case PgAuth.Md5(passwords) =>
        passwords("app") shouldBe Some("pw")
        passwords("other") shouldBe None
      case other =>
        fail(s"Unexpected auth ${other}")
    intercept[IllegalArgumentException](PgServerMain.config(o, _ => None))
    intercept[IllegalArgumentException](PgServerMain.parse(Seq("--nope=1")))
    o.isolation shouldBe Isolation.SI
    PgServerMain.parse(Seq("--iso=ssi")).isolation shouldBe Isolation.SSI
  }

end PgSchemaTest
