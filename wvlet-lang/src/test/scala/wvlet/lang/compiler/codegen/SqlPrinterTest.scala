/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.compiler.codegen

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.DBType.*
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.expr.UnresolvedGroupingKey
import wvlet.uni.test.UniTest

/** Printed SQL says what the text said. `ParserFuzzTest` checks the same with random texts */
class SqlPrinterTest extends UniTest:

  private def print(sql: String, dbType: DBType = DuckDB): String =
    SqlGenerator(CodeFormatterConfig(sqlDBType = dbType))
      .print(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))
      .replaceAll("\\s+", " ")
      .trim

  private def failure(sql: String, dbType: DBType = DuckDB): StatusCode =
    intercept[WvletLangException] {
      print(sql, dbType)
    }.statusCode

  test("should print WITH before or in an INSERT") {
    val sql = "with a as (select 1 as x) insert into t select * from a"
    for db <- List(DuckDB, Trino, Snowflake) do
      print(sql, db) shouldBe "insert into t with a as ( select 1 as x ) select * from a"
    print(sql, Hive) shouldBe "with a as ( select 1 as x ) insert into t select * from a"
    // No table to read
    print("with a as (select 1 as x) insert into t select *") shouldContain "insert into t"
  }

  test("should print ALTER TABLE SET AUTHORIZATION and EXECUTE as Trino reads them") {
    for (principal, form) <- List("alice" -> "alice", "user alice" -> "USER alice") do
      for sql <- List(principal, s"(${principal})") do
        print(s"alter table t set authorization ${sql}", Trino) shouldBe
          s"alter table t set authorization ${form}"
        print(s"alter table t set authorization ${sql}") shouldBe
          s"alter table t set authorization (${form})"
    for assign <- List("=", "=>") do
      val sql = s"alter table t execute optimize(file_size_threshold ${assign} '10MB')"
      print(sql, Trino) shouldContain "(file_size_threshold => '10MB')"
      print(sql) shouldContain "(file_size_threshold = '10MB')"
  }

  test("should print INSERT OVERWRITE for the databases that have it") {
    val sql = "insert overwrite table t select a from s distribute by a"
    print(sql, Hive) shouldBe "insert overwrite table t select a from s distribute by a"
    print(sql, Snowflake) shouldBe "insert overwrite into t select a from s"
    failure(sql, DuckDB) shouldBe StatusCode.NOT_IMPLEMENTED
    failure(sql, Trino) shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should print statements that used to be a comment") {
    for sql <- List(
        "update t set a = 1, b = c where d = 2",
        "use a.b",
        "explain analyze select 1",
        "prepare q as select 1",
        "set session x = 1"
      )
    do
      print(sql) shouldBe sql
    print("prepare q from select 1", Trino) shouldBe "prepare q from select 1"
    print("deallocate prepare q", Trino) shouldBe "deallocate prepare q"
    failure("merge into t using s on t.a = s.a when matched then update set a = 1") shouldBe
      StatusCode.NOT_IMPLEMENTED
  }

  test("should keep the condition of a delete") {
    val sql = "delete from t where (a = 1 or a = 2) and b = 3"
    print(sql) shouldBe sql
    val unit = CompilationUnit.fromWvletString("from t\nwhere a = 1 or a = 2\nwhere b = 3\ndelete")
    val plan = ParserPhase.parseOnly(unit)
    SqlGenerator(CodeFormatterConfig()).print(plan).replaceAll("\\s+", " ").trim shouldBe sql
    // Was `execute sql"delete from t"`
    WvletGenerator(CodeFormatterConfig()).print(plan).trim shouldBe
      "from t\nwhere a = 1 or a = 2\nwhere b = 3\ndelete"
  }

  test("should read what follows a parameter or a window") {
    print("select $1::int as a, $1[1] as b from t where c =$2 and d=?") shouldBe
      "select cast($1 as int) as a, $1[1] as b from t where c = $2 and d = ?"
    print("select ?::int as a from t where ?=b and ?!=c") shouldBe
      "select cast(? as int) as a from t where ? = b and ? != c"
    // The cast is of the zone, as with `'UTC'::text`
    print("select ts at time zone $1::text as a from t") shouldContain "AT TIME ZONE cast($1 as"
    val call = "sum(x) filter (where c) over (partition by y)"
    print(s"select ${call}::int as s from t") shouldContain
      "over (partition by y) as int) as s from t"
    val first = "first_value(x) ignore nulls over (order by i)"
    print(s"select ${first}::int as s from t", Trino) shouldContain "as int) as s from t"
  }

  test("should print recursive CTEs") {
    print("with recursive a as (select 1 as n) select * from a") shouldContain "with recursive a as"
  }

  test("should print every clause of a table definition") {
    print("create or replace table t as select 1 as a") shouldContain "create or replace table t"
    val withFormat = "create table t(a int) with (\"format\" = 'ORC')"
    print(withFormat, Trino) shouldBe withFormat
    failure(withFormat, Snowflake) shouldBe StatusCode.NOT_IMPLEMENTED
    for sql <- List(
        "alter table t add column if not exists a int",
        "alter table t drop column if exists a",
        "alter table t rename column if exists a to b"
      )
    do
      print(sql) shouldBe sql
  }

  test("should print a braced VALUES once") {
    // Printed the select list twice, which counted 1 row
    print("select count(*) from (values (1), (2))") shouldBe
      "select count(*) from (values (1), (2))"
  }

  test("should print nested types in the words of the database") {
    val sql = "select cast(a as array<map<string, array<int>>>) from t"
    print(sql) shouldContain "as map(string,int[])[])"
    print(sql, Trino) shouldContain "as array(map(varchar,array(int))))"
    print(sql, Hive) shouldContain "as array<map<string,array<int>>>)"
    print("select cast(a as row(\"x y\" int, z array(int))) from t") shouldContain
      "as struct(\"x y\" int, z int[]))"
  }

  test("should keep the names of element types") {
    print("select cast(a as array(double precision)) from t") shouldContain "as double[])"
    print("select cast(a as row(x double precision, y character varying(3))) from t") shouldContain
      "as struct(x double, y varchar(3)))"
    print("select cast(a as array(time with time zone)) from t") shouldContain
      "as time with time zone[])"
    print("select cast(a as array<string>) from t", Trino) shouldContain "as array(varchar))"
    print("select cast(a as map<string, float>) from t", Trino) shouldContain
      "as map(varchar,real))"
    print("select cast(a as array(BIGINT)) from t", Trino).toLowerCase shouldContain
      "as array(bigint))"
  }

  test("should print the types that only DuckDB has") {
    print("select cast(a as enum('x', 'y''z')) from t") shouldContain "as enum('x','y''z'))"
    print("select cast(a as union(x int, y varchar)) from t") shouldContain
      "as union(x int,y varchar))"
    print("select a::int < 2 from t") shouldContain "cast(a as int) < 2"
  }

  test("should join after a comma as databases do") {
    // `a, b right join c` is `a, (b right join c)`
    val sql = "select * from a, b right join c on b.x = c.x"
    print(sql) shouldBe sql
    val crossed = "select * from a cross join b right join c on b.x = c.x"
    print(crossed) shouldBe crossed
    val wvlet = CompilationUnit.fromWvletString("from a, b\nright join c on b.x = c.x")
    SqlGenerator(CodeFormatterConfig())
      .print(ParserPhase.parseOnly(wvlet))
      .replaceAll("\\s+", " ")
      .trim shouldBe crossed
    val nested = "select * from a left join (b cross join c) on a.x = c.x"
    print(nested) shouldBe nested
    print("select * from a cross join (b full join c on b.x = c.x)") shouldContain
      "a cross join (b full outer join c on b.x = c.x)"
  }

  test("should print the values of a CASE") {
    print("select case when a then 1 end from t") shouldContain "case when a then 1 end"
  }

  test("should quote a name that is only an underscore") {
    print("select a from \"_\".t") shouldContain "from \"_\".t"
  }

  test("should quote a name that is an upper-case keyword") {
    print("select \"ORDER\" from \"TABLE\"") shouldBe "select \"ORDER\" from \"TABLE\""
  }

  test("should match the columns of USING after a comma with its own table only") {
    print("select * from a, b join c using (x)") shouldContain "from a, b join c using (x)"
    print("select * from a, b join c on k = c.id") shouldContain "from a, b join c on k = c.id"
    print("select * from a, b join c on k.lower() = c.id") shouldContain "from a, b join c on"
  }

  test("should join tightly after a comma around a semi join") {
    val sql = "select * from a, b semi join c on b.x = c.x right join d on b.x = d.x"
    // The left side of the right join has only the rows of b
    print(sql) shouldNotContain "from a, b "
    print("select * from a, b semi join c on b.x = c.x") shouldContain "from a, b where exists"
  }

  test("should refuse LATERAL without a comma or a join") {
    val e = intercept[WvletLangException](print("select * from t lateral (select t.a + 1 as b)"))
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.getMessage shouldContain "LATERAL needs a comma or a join before it"
    for sep <- List(",", "cross join", "join") do
      val on =
        if sep == "join" then
          " on true"
        else
          ""
      ParserPhase.parseOnly(
        CompilationUnit.fromSqlString(
          s"select * from t ${sep} lateral (select t.a + 1 as b) as s${on}"
        )
      )
  }

  test("should keep a column as the condition of a join in Wvlet text") {
    import wvlet.lang.model.expr.JoinOn
    import wvlet.lang.model.plan.Join
    def conditionOf(unit: CompilationUnit) =
      var found = List.empty[Any]
      ParserPhase
        .parseOnly(unit)
        .traverse { case j: Join =>
          found :+= j.cond
        }
      found
    val sql  = CompilationUnit.fromSqlString("select * from a join b on ok")
    val text = WvletGenerator().print(ParserPhase.parseOnly(sql))
    text shouldContain "on (ok)"
    conditionOf(CompilationUnit.fromWvletString(text)) shouldMatch { case List(_: JoinOn) =>
    }
    // c may have a column ok, too, which the condition doesn't see
    val joined = ParserPhase.parseOnly(
      CompilationUnit.fromSqlString("select * from c, a join b on ok")
    )
    WvletGenerator().print(joined).replaceAll("\\s+", " ") shouldContain "{ from a join b"
  }

  test("should print the words DEFAULT and ALL that aren't names") {
    print("insert into t values (DEFAULT, 1), (default, \"default\")") shouldBe
      "insert into t values (DEFAULT, 1), (default, \"default\")"
    print("select * from t order by ALL desc") shouldBe "select * from t order by ALL desc"
    print("select * from t order by \"all\"") shouldBe "select * from t order by \"all\""
  }

  test("should print an enum in another type") {
    print("select cast(a as struct(k enum('x', 'y''z'))) from t") shouldContain
      "struct(k enum('x','y''z'))"
    print("select cast(a as struct(k enum('a (x)', 'b'))) from t") shouldContain
      "struct(k enum('a (x)','b'))"
    print("select cast(a as struct(m map(varchar, enum('x')))) from t") shouldContain "enum('x')"
    failure("select cast(a as struct(k enum('x' 'y'))) from t") shouldBe StatusCode.SYNTAX_ERROR
    print("select cast(a as enum('x', 'y')[]) from t") shouldContain "enum('x','y')[]"
  }

  test("should print a sampling percentage without its leading zero") {
    print("select * from t tablesample system (.5)") shouldContain "(0.5%)"
    print("select * from t tablesample system (0.5%)") shouldContain "(0.5%)"
  }

  test("should print SHOW without the defaults of a session") {
    print("show tables") shouldBe
      "select table_name as name from information_schema.tables order by name"
  }

  test("should read a condition in an IN list") {
    print("select a in (true, not b) from t") shouldContain "a in (true, not b)"
  }

  test("should print EXPLAIN of an INSERT") {
    print("select map(?, 1)") shouldContain "{(?): 1}"
    print("select a from t where a = + ?") shouldContain "+ ?"
    print("explain insert into t select 1 as a") shouldBe "explain insert into t select 1 as a"
  }

  test("should print rows of VALUES that hold an array") {
    print("select * from (values (1), a = b in (c)) as t(x)", Trino) shouldContain
      "(values (1), (a = (b in (c))))"
    print("select * from (values array[1, 2]) as t(a)") shouldContain "(values ([1, 2])) as t(a)"
  }

  test("should print a subscript of a JSON value") {
    print("select json '[1]'[1]") shouldBe "select ('[1]'::JSON)[1]"
    print("select first(f(x) ignore nulls) over (order by y) from t") shouldContain
      "(f(x) ignore nulls) over (order by y)"
  }

  test("should print the position of a new column") {
    print("alter table t add column a int after \"b c\"", Trino) shouldContain "after \"b c\""
    print("alter table t add column a int after `b c`", Hive) shouldContain "after `b c`"
    failure("alter table t add column a int first") shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should set the variables of a session in the words of the database") {
    print("alter session set x = 1", Trino) shouldBe "set session x = 1"
    print("alter session set x = 1", Snowflake) shouldBe "alter session set x = 1"
    print("alter session reset x") shouldBe "reset session x"
    print("reset session x", Snowflake) shouldBe "alter session unset x"
    print("reset x") shouldBe "reset x"
    failure("alter session reset all") shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should read and print lambdas with quoted names") {
    print("select filter(a, \"time\" -> \"time\" > 1) from t") shouldContain
      "lambda \"time\": \"time\" > 1"
    print("select filter(a, lambda \"time\": \"time\" > 1) from t", Trino) shouldContain
      "\"time\" -> \"time\" > 1"
    failure("select f(() -> 1)") shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should print a lateral view without column names") {
    print("select id from o lateral view explode(items) i", Hive) shouldBe
      "select id from o lateral view explode(items) i"
    print("select id from o lateral view explode(items) i as x", Hive) shouldContain "i as x"
  }

  test("should print the clauses of function calls") {
    print("select json_object(key 'a' value 1, key 'b' value 2)", Trino) shouldContain
      "KEY 'a' VALUE 1, KEY 'b' VALUE 2"
    failure("select json_object(key 'a' value b absent on null) from t") shouldBe
      StatusCode.NOT_IMPLEMENTED
    print("select f(a, b) as (x, y) from t", Hive) shouldContain "f(a, b) as (x, y)"
    print("select 3d") shouldBe "select 3.0e0"
    print("select - ?") shouldBe "select - ?"
  }

  test("should reject a map with a key but no value") {
    failure("select map(a) from t") shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should print map(a, b) as a call when it can be a map of two lists") {
    for db <- List(DuckDB, Trino, Hive, Snowflake) do
      print("select map(ks, vs) from t", db) shouldBe "select map(ks, vs) from t"
    print("select map(f(a), b) from t") shouldContain "map(f(a), b)"
    print("select map(a, null) from t") shouldContain "map(a, null)"
    print("select map(array[1], vs) from t") shouldContain "map([1], vs)"
    print("select map(cast(a as array<int>), b) from t") shouldContain "map(cast(a as int[]), b)"
    // DuckDB rejects lists of different lengths
    print("select map(array[1, 2], array[3])") shouldContain "map([1, 2], [3])"
  }

  test("should print pairs of a key and a value in the form of the database") {
    for (sql, duckdb, trino, hive) <- List(
        ("map('k', a)", "MAP {'k': a}", "MAP(ARRAY['k'], ARRAY[a])", "map('k', a)"),
        ("map(a, 1)", "MAP {a: 1}", "MAP(ARRAY[a], ARRAY[1])", "map(a, 1)"),
        (
          "map(cast(concat(a, b) as varchar), c)",
          "MAP {cast(concat(a, b) as string): c}",
          "MAP(ARRAY[cast(concat(a, b) as varchar)], ARRAY[c])",
          "map(cast(concat(a, b) as string), c)"
        ),
        ("map(a, b, c, d)", "MAP {a: b, c: d}", "MAP(ARRAY[a, c], ARRAY[b, d])", "map(a, b, c, d)"),
        ("map(array[a], array[b])", "MAP {a: b}", "MAP(ARRAY[a], ARRAY[b])", "map(a, b)"),
        ("map {a: b}", "MAP {a: b}", "MAP(ARRAY[a], ARRAY[b])", "map(a, b)"),
        ("map()", "MAP {}", "MAP(ARRAY[], ARRAY[])", "map()")
      )
    do
      for (db, expected) <- List(DuckDB -> duckdb, Trino -> trino, Hive -> hive) do
        (sql, db, print(s"select ${sql} from t", db)) shouldBe
          (sql, db, s"select ${expected} from t")
  }

  test("should reject a map of two lists for Hive") {
    val e = intercept[WvletLangException] {
      print("select map(array[1], vs) from t", Hive)
    }
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "map(key1, value1, key2, value2, ...)"
  }

  test("should reject SQL that would print as another query") {
    for sql <- List(
        "select a, b from t group by a b",
        "select a from t group by",
        "select a, count(*) from t group by all",
        "select a from select a from t",
        "select * from (values (1)) as t(a: int)",
        "select cast(a as row(b int, c int c)) from t",
        "select cast(a as array(1)) from t",
        "select cast(a as numeric<string>) from t",
        "select * from map(a, b)",
        "show tables like not 'a'",
        "select f(* -> 1) from t",
        "select map(*, 1) from t",
        "select cast(a as row('k', v int)) from t",
        "select sum(a) over (order by b) filter (where a > 1) from t",
        "select cast(a as array<map<select, int>>) from t",
        "select sum(a) over (order by b) over (order by c) from t",
        "select main.from(a) from t",
        "select `a b` 'x' from t",
        "select map('', a) from t order by 8",
        "select cast(a as row(k rlike 'x')) from t",
        "select \"\" 'x' from t",
        "select Null 'x' from t",
        "select * from t lateral view map('a', b) u as c",
        "select map {'a': *} from t",
        "select array[*, 1] from t",
        "select order 'x' from t",
        "select cast(a as row(k int is null)) from t",
        "select cast(a as enum('x' y)) from t"
      )
    do
      failure(sql) shouldBe StatusCode.SYNTAX_ERROR
  }

  test("should put a method that prints as an operator in parentheses next to an operator") {
    print("select a.in(1) = b from t") shouldContain "(a in (1)) = b"
    print("select a between 1 and b.in(2) from t") shouldContain "and (b in (2))"
  }

  test("should read NULL as a key of json_object, and as its clause before ON") {
    print("select json_object(null, 1)") shouldContain "json_object(null, 1)"
    print("select json_object('a', 1 null on null)", Trino).toLowerCase shouldContain "null on null"
  }

  test("should keep the names of fields inside a type that isn't known") {
    print("select cast(a as f(row(b int, c varchar))) from t") shouldContain "b int, c varchar"
  }

  test("should say that a sample of a number of rows is not a percentage") {
    print("select * from t tablesample bernoulli (10 rows)") shouldContain "bernoulli (10 rows)"
  }

  test("should refuse * as the name of a query, an alias, or a parameter") {
    for sql <- Seq(
        "with * as (select 1) select 1",
        "select * from (select 1) as *(a)",
        "select f(a, (p, *) -> p) from t"
      )
    do
      failure(sql) shouldBe StatusCode.SYNTAX_ERROR
  }

  test("should group by a subquery that selects several columns") {
    print("select a from t group by (select max(b), c from u), a").replace(" )", ")") shouldContain
      "from u), a"
  }

  test("should refuse a quoted name that is no name of a type, and a window of extract") {
    for sql <- Seq(
        "select 1::\"su[m\"(1)",
        "select 1::\"3um\"(1)",
        "select a::\"\"()",
        "create table t(a 154)",
        "select null::_()",
        "create table t(a int, b\".\"(50))",
        "select Map() over (order by a) from t",
        "create table * (a) as select 1",
        "select extract(minute from a) over (order by b) from t"
      )
    do
      failure(sql) shouldBe StatusCode.SYNTAX_ERROR
    print("select a::int[3], b::varchar[] from t") shouldContain "int[3]"
  }

  test("should call a function of a schema in FROM") {
    print("select * from s.in(10)") shouldContain "s.\"in\"(10)"
    print("select a::decimal(10, 2) from t") shouldContain "decimal(10,2)"
    print("select a::__status, b::_2d from t") shouldContain "__status"
  }

  test("should trim a column named leading") {
    print("select trim(Leading, 'x') from t", DBType.Trino) shouldContain "trim('x' from Leading)"
    print("select trim(leading 'x' from a) from t") shouldContain "trim(LEADING 'x' from a)"
  }

  test("should quote the table of SHOW STATS") {
    print("show stats for a.\"b.\"", DBType.Trino) shouldContain "for a.\"b.\""
    print("show create table a.\"b*c\"", DBType.Trino) shouldContain "table a.\"b*c\""
  }

  test("should keep the numbers of a computed sampling percentage as written") {
    print("select * from t tablesample bernoulli (x > 150.0)") shouldContain "(x > 150.0)"
    print("select * from t tablesample bernoulli (15.0)") shouldContain "(15%)"
    print("select * from t tablesample bernoulli (15.0)", Trino) shouldContain "(15)"
  }

  test("should print a computed time zone in parentheses") {
    print("select a at time zone (not b) from t") shouldContain "ZONE (not b)"
    print("select a at time zone 'UTC' from t") shouldContain "ZONE 'UTC'"
  }

  test("should print the attributes of columns and the keys of CREATE TABLE") {
    print("create or replace table t (a int)") shouldBe "create or replace table t(a int)"
    val inOrder = print("create table t (a int not null default 0, b int)")
    print("create table t (a int default 0 not null, b int)") shouldBe inOrder
    print("create table t (a boolean default 1 = 1 not null)") shouldContain "1 = 1"
    print("create table t (a int default case when 1 not in (2) then 1 end not null)") shouldContain
      "not in"
    print("create table t (a boolean default 1 between 0 and 2 not null)") shouldContain "0 and 2"
    val inColumn = print("create table t (id int primary key, a int unique)")
    inColumn shouldContain "id int primary key"
    inColumn shouldContain "a int unique"
    for keys <- List(
        "primary key (id), unique (a)",
        "constraint pk primary key (id), constraint u unique (A)"
      )
    do
      print(s"create table t (id int, a int, ${keys})") shouldBe inColumn
    // These words are names before a type
    print("create table t (\"primary\" int, constraint int, unique varchar)") shouldContain "unique"
    failure("create table t (a int, b int, primary key (a, b))") shouldBe StatusCode.NOT_IMPLEMENTED
    failure("create table t (a int, primary key (b))") shouldBe StatusCode.COLUMN_NOT_FOUND
  }

  test("should assign to quoted columns") {
    print("update t set \"a\" = 1, b = 2, where c = 3") shouldBe
      "update t set a = 1, b = 2 where c = 3"
    print("update t set \"Total Sum\" = 1") shouldContain "\"Total Sum\" = 1"
    val merge = ParserPhase.parseOnly(
      CompilationUnit.fromSqlString("""merge into t as "T2" using s as "s2" on "T2".id = "s2".id
          |when matched then update set "a" = "s2".a""".stripMargin)
    )
    merge.toString shouldContain "UpdateAssignment"
    failure("update t set") shouldBe StatusCode.SYNTAX_ERROR
    failure("update t set where a = 1") shouldBe StatusCode.SYNTAX_ERROR
  }

  test("should read json and decimal as names unless a value follows") {
    print("select json, t.decimal from t where json is not null") shouldBe
      """select "json", t."decimal" from t where "json" is not null"""
    print("select decimal from t group by decimal") shouldBe
      "select \"decimal\" from t group by \"decimal\""
    print("select json + 1, json(a) from t") shouldContain "(a)"
    print("select json '{}'") shouldContain "'{}'"
    print("select decimal '1.5'") shouldContain "1.5"
  }

  test("should bind IN, LIKE, and BETWEEN more tightly than a comparison") {
    for (sql, expected) <- List(
        "0 = 5 in (1, 2)"                 -> "0 = (5 in (1, 2))",
        "a <> b not in (1)"               -> "a != (b not in (1))",
        "a = b like 'x%'"                 -> "a = (b like 'x%')",
        "a < b between 1 and 2"           -> "a < (b between 1 and 2)",
        "a = b not between 1 and 2"       -> "a = (b not between 1 and 2)",
        "a in (1) = b"                    -> "(a in (1)) = b",
        "a = b is null"                   -> "(a = b) is null",
        "a is distinct from b = c"        -> "a is distinct from (b = c)",
        "a is not distinct from b in (1)" -> "a is not distinct from (b in (1))",
        "a = b in (1) and c"              -> "a = (b in (1)) and c"
      )
    do
      print(s"select ${sql} as x") shouldBe print(s"select ${expected} as x")
    for sql <- List("a = b in (1) = c", "a = b = c", "a between 1 and 2 in (3)") do
      failure(s"select ${sql}") shouldBe StatusCode.SYNTAX_ERROR
  }

  test("should keep the precedence of SQL in Wvlet text") {
    val plan = ParserPhase.parseOnly(CompilationUnit.fromSqlString("select a = b in (1, 2) from t"))
    WvletGenerator().print(plan) shouldContain "a = (b in (1, 2))"
  }

  test("should print a comparison at the start of a select item so that Wvlet gives it no name") {
    for condition <- List(
        "a = b and c",
        "a = b or c",
        "a = b and c and d",
        "a = b is null",
        "(a = b) in (true)",
        "count = b or c"
      )
    do
      val plan = ParserPhase.parseOnly(
        CompilationUnit.fromSqlString(s"select ${condition}, 1 from t group by ${condition}")
      )
      val text = WvletGenerator().print(plan)
      debug(text)
      val read = ParserPhase.parseOnly(CompilationUnit.fromWvletString(text))
      read.collectExpressions {
        case c: SingleColumn =>
          !c.nameExpr.isEmpty
        case k: UnresolvedGroupingKey =>
          !k.name.isEmpty
      } shouldBe Nil
  }

end SqlPrinterTest
