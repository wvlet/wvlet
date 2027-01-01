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
package wvlet.lang.engine

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.lang.engine.generated.KnownDifferences.Language
import wvlet.uni.cloud.parquet.*
import wvlet.uni.cloud.parquet.format.LogicalType
import wvlet.uni.cloud.parquet.format.PhysicalType
import wvlet.uni.cloud.parquet.format.Repetition
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import scala.util.Using

/** Struct and map values have a static type, so they print and report their type as in DuckDB */
class EngineStructMapTypeTest extends UniTest:
  private val runner = DifferentialRunner()

  private def differences(cases: Seq[(Language, String, String)]): Seq[String] = cases.flatMap {
    (lang, q, oracle) =>
      val (d, e) = runner.results(KnownDifferences.Entry("t", "", lang, q, "", "", Some(oracle)))
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
  }

  private def sql(queries: String*): Unit =
    differences(queries.map(q => (Language.Sql, q, q))) shouldBe Seq.empty

  private def flow(pairs: (String, String)*): Unit =
    differences(pairs.map((f, s) => (Language.Flow, f, s))) shouldBe Seq.empty

  test("structs print and report their type as in DuckDB") {
    flow(
      "select {x: 1, y: 'ab', w: [1, 2], v: {d: 1.5}} as s" ->
        "select {'x': 1, 'y': 'ab', 'w': [1, 2], 'v': {'d': 1.5}} s",
      "select typeof({a: 1, b: [1], c: {d: 'x'}}) as t" ->
        "select typeof({'a': 1, 'b': [1], 'c': {'d': 'x'}}) t",
      "select {x: 1, y: 'a b', z: 'it''s, ok', e: ''}::varchar as s" ->
        "select ({'x': 1, 'y': 'a b', 'z': 'it''s, ok', 'e': ''})::VARCHAR s",
      "select [{a: 1}, {a: 2}]::varchar as s" -> "select [{'a': 1}, {'a': 2}]::VARCHAR s"
    )
  }

  test("structs compare, widen, and write JSON as in DuckDB") {
    flow(
      "select {a: 1}::variant = {a: 1::bigint}::variant as e" ->
        "select {'a': 1}::variant = {'a': 1::bigint}::variant e",
      "select [{a: '2020-01-01'::date}, {a: null}] as l" ->
        "select [{'a': '2020-01-01'::date}, {'a': null}] l",
      "select {d: '2020-01-01'::date, l: ['2020-01-02'::date]}::json::varchar as j" ->
        "select {'d': '2020-01-01'::date, 'l': ['2020-01-02'::date]}::json::varchar j"
    )
    sql("select (MAP {date '2020-01-01': [date '2020-01-02']})::JSON::VARCHAR")
    // DuckDB's field names are case-insensitive: a type with a name twice fails
    val (_, engine) = runner.results(
      KnownDifferences.Entry(
        "t",
        "",
        Language.Sql,
        "select NULL::STRUCT(a INT, A INT)",
        "",
        "",
        None
      )
    )
    engine.toString shouldContain "Duplicate field"
  }

  test("maps print and report their type as in DuckDB") {
    sql(
      "select (MAP {1: 'a', 2: NULL})::VARCHAR, typeof(MAP {1: 'a'})",
      "select (MAP {'a b': 'null'})::VARCHAR, (MAP {'k': [date '2020-01-01']})::VARCHAR",
      "select map([1, 2], ['a', 'b'])::VARCHAR, map_keys(MAP {1: 'a'}), map_values(MAP {1: 'a'})",
      "select (MAP {1: 'a'})[1], typeof((MAP {1: 'a'})[1])"
    )
  }

  test("histogram is a map sorted by value") {
    sql(
      "select histogram(x)::VARCHAR from (values (3), (1), (2), (1)) t(x)",
      "select histogram(x)::VARCHAR from (values ('b'), ('a'), (NULL)) t(x)"
    )
  }

  test("list columns of Parquet files have their elements' type") {
    val dir = Paths.get("target/engine-test/parquet-list-type").toAbsolutePath
    Files.createDirectories(dir)
    val file = dir.resolve("lists.parquet").toString
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        st.execute(s"""copy (
             |select 1 as id, [1, 2, NULL]::int[] as i, [3000000000]::bigint[] as b,
             |  ['a b', NULL, ''] as s, [date '2020-01-02', NULL] as d,
             |  [timestamp '2020-01-01 01:02:03.5'] as t, [1.25, 2.5]::decimal(9, 2)[] as c,
             |  [1.5::double] as f, [true, false] as o, [[1, 2], [], NULL]::int[][] as n,
             |  [{'x': 1, 'd': [date '2020-01-03']}, NULL] as r, [MAP {'k': 1}] as m,
             |  ['ab'::blob] as y, [time '01:02:03'] as h, [18446744073709551615::ubigint] as u
             |union all
             |select 2, [], [], [], [], [], [], [], [], [], [], [], [], [], []
             |union all
             |select 3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
             |) to '${file}' (format parquet)""".stripMargin)
      }
    }
    val columns = Seq("i", "b", "s", "d", "t", "c", "f", "o", "n", "r", "m", "h")
    sql(
      columns.map(c => s"select id, ${c}, ${c}[1] from '${file}' order by id") ++
        columns.map(c => s"select id, ${c}::VARCHAR, typeof(${c}) from '${file}' order by id")*
    )
    sql(
      s"select u::VARCHAR from '${file}' order by id",
      s"select id, hex(y[1]) from '${file}' order by id",
      s"select id, e from '${file}' cross join unnest(d) as u(e) order by id, e",
      s"select sum(e) from '${file}' cross join unnest(c) as u(e)",
      s"select i, count(*) from '${file}' group by i order by i",
      s"select a.id, b.id from '${file}' a join '${file}' b on a.d = b.d order by a.id",
      s"select max(d), min(t) from '${file}'",
      s"select list_concat(i, [9]), list_contains(s, 'a b'), len(n) from '${file}' order by id",
      s"select r[1].d[1], r[1].x + 1 from '${file}' order by id",
      s"select id from '${file}' where d[1] = date '2020-01-02'",
      s"select i from '${file}' union all select [1.5] order by 1"
    )
  }

  /** A query over a folder of two files that hold `first` and `second` as column v */
  private def folderQuery(name: String, first: String, second: String): String =
    val dir = Paths.get(s"target/engine-test/mixed-nested/${name}").toAbsolutePath
    Files.createDirectories(dir)
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        st.execute(s"copy (select 1 as id, ${first} as v) to '${dir}/a.parquet'")
        st.execute(s"copy (select 2 as id, ${second} as v) to '${dir}/b.parquet'")
      }
    }
    s"select id, v, v::VARCHAR from '${dir}/*.parquet' order by id"

  test("nested columns of a folder have the first file's type, and other files' values widen") {
    sql(
      folderQuery("double-int", "[1.5]::double[]", "[2]::int[]"),
      folderQuery("bigint-int", "[3000000000]::bigint[]", "[2]::int[]"),
      folderQuery("map", "MAP {'k': 1.5::double}", "MAP {'k': 2::int}"),
      folderQuery("struct", "{'n': 1::bigint}", "{'n': 2::int}"),
      folderQuery("null", "[NULL]", "[NULL, NULL]").replace("id, v,", "id, typeof(v),"),
      folderQuery("same", "[date '2020-01-01']", "[date '2020-01-02']")
    )
  }

  test("a folder whose files hold a column with types that don't widen is an error") {
    val (day, time) = ("date '2020-01-02'", "timestamp '2020-01-01 00:00:00'")
    for (name, first, second) <- Seq(
        ("column", time, day),
        ("list", s"[${time}]", s"[${day}]"),
        ("struct-field", s"{'d': ${time}}", s"{'d': ${day}}")
      )
    do
      val q           = folderQuery(s"error-${name}", first, second)
      val (_, engine) = runner.results(
        KnownDifferences.Entry("t", "", Language.Sql, q, "", "", None)
      )
      engine.toString shouldContain "different types"
  }

  test("search a list for the text of a date, or for a date among timestamps") {
    sql("""select list_contains([date '2020-01-02'], '2020-01-02'),
        |  list_position([date '2020-01-01', date '2020-01-02'], '2020-01-02'),
        |  list_contains([1, 2], '2'), list_contains([time '01:00:00'], '01:00:00'),
        |  list_contains([timestamp '2020-01-02'], date '2020-01-02'),
        |  list_contains([date '2020-01-02'], timestamp '2020-01-02 01:00:00'),
        |  list_contains([1.5], 1.5::double), list_contains(['a'], 'a'),
        |  list_contains([date '2020-01-02'], NULL)""".stripMargin)
  }

  test("struct and map columns of Parquet files have their fields' types") {
    val dir = Paths.get("target/engine-test/struct-map-type").toAbsolutePath
    Files.createDirectories(dir)
    val file = dir.resolve("sm.parquet").toString
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        st.execute(s"""copy (select {'d': date '2020-01-02', 't': timestamp '2020-01-01 01:02:03',
             |'f': 1.5::float, 'l': [date '2020-01-03'], 'n': {'x': 'a b'}} as s,
             |{'u': 18446744073709551615::ubigint} as u,
             |MAP {'k': date '2020-01-04'} as m) to '${file}' (format parquet)""".stripMargin)
      }
    }
    sql(
      s"select s::VARCHAR, m::VARCHAR from '${file}'",
      s"select s, m from '${file}'",
      s"select s.d, s.l[1], m['k'] from '${file}'",
      s"select u.u::VARCHAR from '${file}'"
    )
  }

  test("list_concat widens the struct and map elements of its lists, as DuckDB") {
    flow(
      "select list_concat([{a: 1}], [{a: 2.5}]) as l" ->
        "select list_concat([{'a': 1}], [{'a': 2.5}]) l",
      "select list_concat([{a: 1}], [{b: 2}]) as l" ->
        "select list_concat([{'a': 1}], [{'b': 2}]) l",
      "select list_concat([{a: 1, b: 2}], [{a: 3}]) as l" ->
        "select list_concat([{'a': 1, 'b': 2}], [{'a': 3}]) l",
      "select list_concat([{d: '2020-01-01'::date}], [{d: '2020-01-01 01:00:00'::timestamp}]) as l" ->
        "select list_concat([{'d': date '2020-01-01'}], [{'d': timestamp '2020-01-01 01:00:00'}]) l",
      "select list_concat([{a: 1}], [{A: 2.5}]) as l" ->
        "select list_concat([{'a': 1}], [{'A': 2.5}]) l",
      "select list_concat([{a: [1]}], [{a: [2.5]}]) as l" ->
        "select list_concat([{'a': [1]}], [{'a': [2.5]}]) l",
      "select typeof(list_concat([{a: 1}], [{b: 2}])) as t" ->
        "select typeof(list_concat([{'a': 1}], [{'b': 2}])) t"
    )
    sql(
      "select list_concat([MAP{'a':1}], [MAP{'b':2.5}]) l",
      "select typeof(list_concat([MAP{'a':1}], [MAP{'b':2.5}])) t",
      "select list_concat([MAP{'a':date '2020-01-01'}], [MAP{'b':timestamp '2020-01-01 01:00:00'}]) l"
    )
    for q <- Seq(
        "select list_concat([MAP{'a':1}], [MAP{1:2}]) l",
        "select list_concat([MAP{'a':1}], [MAP{'b':'x'}]) l"
      )
    do
      val (d, e) = runner.results(KnownDifferences.Entry("t", "", Language.Sql, q, "", "", Some(q)))
      (d.startsWith("error:") && e.startsWith("error:")) shouldBe true
    val (d, e) = runner.results(
      KnownDifferences.Entry(
        "t",
        "",
        Language.Flow,
        "select list_concat([{a: 1}], [{a: 'x'}]) as l",
        "",
        "",
        Some("select list_concat([{'a': 1}], [{'a': 'x'}]) l")
      )
    )
    (d.startsWith("error:") && e.startsWith("error:")) shouldBe true
  }

  // A list of the 2-level form, whose repeated group is the element by its name
  test("structs of a list keep their one unsigned field") {
    val path = Seq("items", "items_tuple", "v")
    val v    = ParquetField.Primitive(
      "v",
      Repetition.OPTIONAL,
      PhysicalType.INT64,
      0,
      Some(LogicalType.Integer(64, false)),
      path,
      maxDefinitionLevel = 3,
      maxRepetitionLevel = 1,
      columnIndex = 0
    )
    val tuple = ParquetField.Group(
      "items_tuple",
      Repetition.REPEATED,
      None,
      path.take(2),
      2,
      1,
      IndexedSeq(v)
    )
    val items = ParquetField.Group(
      "items",
      Repetition.OPTIONAL,
      Some(LogicalType.List),
      path.take(1),
      1,
      0,
      IndexedSeq(tuple)
    )
    val root = ParquetField.Group("schema", Repetition.REQUIRED, None, Nil, 0, 0, IndexedSeq(items))
    val dir  = Files.createTempDirectory("wvlet-struct-list")
    val file = IOPath.parse(dir.resolve("items.parquet").toString)
    val w    = Parquet.newRecordWriter(file, ParquetSchema(root))
    w.write(Map("items" -> Seq(Map("v" -> 7L))))
    w.close()
    try
      // A bare number instead of the struct has no field v
      val q = s"select e.v as v from (select unnest(items) as e from '${file.path}')"
      val r = runner.results(KnownDifferences.Entry("t", "", Language.Sql, q, "", "", None))._2
      r.split(": ", 2).last shouldBe "(7)"
    finally
      Files.deleteIfExists(dir.resolve("items.parquet"))
      Files.deleteIfExists(dir)
  }

end EngineStructMapTypeTest
