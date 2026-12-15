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

end EngineStructMapTypeTest
