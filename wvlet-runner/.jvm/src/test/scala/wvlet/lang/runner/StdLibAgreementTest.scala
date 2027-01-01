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
package wvlet.lang.runner

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.lsp.StdLibReference
import wvlet.lang.engine.StdLibExamples
import wvlet.lang.runner.connector.trino.TestTrinoServer
import wvlet.uni.test.TestTag.Integration
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

/**
  * Runs the examples of the standard library on Trino and Hive, and compares their rows with those
  * of the Wvlet engine. The examples that fail or differ are listed in
  * `spec/stdlib-agreement/<engine>.tsv`, and all rows are in `target/stdlib-agreement/<engine>.tsv`
  */
class StdLibAgreementTest extends UniTest:
  import EngineAgreement.*

  // Where engines are known to disagree, and the documented examples don't show it
  private val edgeCases: List[(String, String)] = List(
    "'a.b|c'.split('.')",
    "'a.b|c'.split('|')",
    "'a,,b,'.split(',')",
    "'abc'.replace('', 'x')",
    "0.5.acosh",
    "2.0.atanh",
    "1.0.atanh",
    "(-1.0).atanh",
    "'2024-03-10 01:30:00'.to_timestamp.diff_seconds('2024-03-10 04:30:00'.to_timestamp)",
    "'2024-03-11 00:00:10'.to_timestamp.diff_minutes('2024-03-10 23:59:50'.to_timestamp)",
    "'2024-03-13 10:20:30'.to_timestamp.truncate_to('decade')",
    "'2024-02-29'.to_date.add_months(1)",
    "'2024-01-31'.to_date.add_months(1)",
    "'2024-02-29'.to_date.add_years(1)",
    "'2024-02-29 10:11:12'.to_timestamp.add_months(1)",
    "'2024-01-31'.to_date.diff_months('2024-02-01'.to_date)",
    "'2024-12-31'.to_date.diff_years('2025-01-01'.to_date)",
    "'2024-03-18 09:00:00'.to_timestamp.diff_days('2024-03-15 10:00:00'.to_timestamp)",
    "'2024-03-15 10:59:59'.to_timestamp.diff_hours('2024-03-15 11:00:00'.to_timestamp)",
    "'2024-03-10 01:30:00'.to_timestamp.diff_hours('2024-03-10 04:30:00'.to_timestamp)",
    "'2024-03-15 10:05:09'.to_timestamp.format('%Y-%m-%dT%H:%M:%S')",
    "'2024-03-15 10:05:09'.to_timestamp.format('%A, %B %d at %H')",
    "'2024-03-15'.to_date.format('%d %b %Y')",
    "'2024-03-15 15:05:09'.to_timestamp.format('%a %I:%M %p, day %j of %y')",
    "from [[2], [null], [1]] as t(x) select x, row_number() over (order by x desc) as r order by r",
    "'2024-03-13'.to_date.truncate_to('week')",
    "'2024-05-13'.to_date.truncate_to('quarter')",
    "'2024-03-13'.to_date.truncate_to('day')",
    "'2024-03-13 10:20:30'.to_timestamp.truncate_to('minute')",
    "'2024-03-13 10:20:30'.to_timestamp.truncate_to('week')",
    "'2024-03-13 10:20:30'.to_timestamp.truncate_to('month')",
    "'2024-03-17'.to_date.extract('dow')",
    "'2024-03-17'.to_date.extract('isodow')",
    "'2024-03-17'.to_date.extract('week')",
    "'2021-01-01'.to_date.iso_year",
    "from [['a', 3], ['b', null], ['c', 1]] as t(n, s) agg n.min_by(s)",
    "from [['a', 3], ['b', null], ['c', 1]] as t(n, s) agg n.max_by(s)",
    "from [['a', 1], [null, 9]] as t(n, s) agg n.max_by(s)",
    "from [[1], [2], [3], [4]] as t(x) agg x.median",
    "from [[7]] as t(x) agg x.variance",
    "from [[1, 2], [2, 4], [3, null]] as t(x, y) agg y.corr(x)",
    "from [[1], [null], [3]] as t(x) agg x.avg as a, x.count as c, x.sum as s",
    "from [[2], [null], [1]] as t(x) order by x",
    "from [[2], [null], [1]] as t(x) order by x desc",
    "7 / 2",
    "-7 / 2",
    "'2024-03-15'.to_date.format('%I:%M:%S.%f %p')",
    "from [[7, 2]] as t(a, b) select x = (a + 1) / (b + 1), y = 10 - a / b",
    "7 / 0",
    "7 % -3",
    "7.div(-2)",
    "2.7::real.to_int",
    "(-2.7)::real.to_long",
    "from [[1, 2.5], [2, null]] as t(k, x) group by k agg x.to_array as a order by k",
    "from [['a', 1], [null, 2], ['b', 3]] as t(s, n) agg s.to_array.size",
    "from [[1, 'a'], [1, null], [2, null]] as t(k, s) group by k agg s.string_agg(',') as a order by k",
    "from [[1], [2]] as t(x) where x > 5 agg x.count_if(x > 1)",
    "from [[1], [null]] as t(x) agg x.count_if(x > 1)",
    "from [[1], [2]] as t(k) select k, if k = 1 then [1, 2] else null as a select k, a.size as n order by k",
    "from [[1], [2]] as t(k) select k, if k = 1 then [1, 2] else null as a select k, a.length as n order by k",
    "[1, 1, 2, null].exclude([2])",
    "[1, 1, 2].exclude([3])",
    "[1, 2].exclude([1, null])",
    "from [[2], [5]] as t(x) agg [1, 2, 3].exclude(x.to_array)",
    "from [[1], [2]] as t(k) select k, if k = 1 then [1, 2] else null as a select k, [2, 3].exclude(a) as r order by k",
    "[1, null].contains(2)",
    "[1, null].contains(1)",
    "from [[1], [2]] as t(k) select k, if k = 1 then [1, 2] else null as a select k, a.contains(2) as r order by k",
    "[3, null, 3, 1].distinct.sort",
    "[1, null].index_of(2)",
    "[3, null, 1].sort",
    "from [[1], [null]] as t(a) select range(a, 3) as r order by a",
    """'{"a": {"b": 1}, "c": [1, 2], "d": null, "f": "x", "g": true}'.json_extract_string('$.a')""",
    """'{"a": {"b": 1}, "c": [1, 2], "d": null, "f": "x", "g": true}'.json_extract_string('$.c')""",
    """'{"a": {"b": 1}, "c": [1, 2], "d": null, "f": "x", "g": true}'.json_extract_string('$.d')""",
    """'{"a": {"b": 1}, "c": [1, 2], "d": null, "f": "x", "g": true}'.json_extract_string('$.f')""",
    """'{"a": {"b": 1}, "c": [1, 2], "d": null, "f": "x", "g": true}'.json_extract_string('$.g')""",
    "'abc'.ends_with('')",
    "'2024-03-15 10:30:45'.to_timestamp.to_json",
    "1.5.to_double.to_json",
    "true.to_json",
    "'=' + '2026-01-31 10:30:00.123'.to_timestamp.to_string",
    "'=' + '2026-01-31 10:30:00.120'.to_timestamp.to_string",
    "'=' + '2026-01-31 10:30:00'.to_timestamp.to_string",
    // Declared as a double, but a decimal or an integer on Trino
    "3.14159.round(2).to_string",
    "from [[3], [4]] as t(age) agg age.sum.round(1).to_string",
    // After a text, as numbers are compared by their value
    "'=' + 1.5.to_double.to_string",
    "'=' + 100.0.to_double.to_string",
    "'=' + 0.1.to_double.to_string",
    "'=' + 0.0.to_double.to_string",
    "'=' + 123456789.125.to_double.to_string",
    "'=' + 0.0001.to_double.to_string",
    "'=' + 0.00001.to_double.to_string",
    "'=' + '1e15'.to_double.to_string",
    "'=' + '1e16'.to_double.to_string",
    "'=' + '-1.25e17'.to_double.to_string",
    "'=' + '1.5e-7'.to_double.to_string",
    "'=' + '1e100'.to_double.to_string",
    "'=' + 'NaN'.to_double.to_string",
    "'=' + '-Infinity'.to_double.to_string",
    "'=' + 1.5::real.to_string",
    "'=' + 0.1::real.to_string",
    "'　 a b 　'.trim",
    "'　 a b 　'.ltrim.length",
    "'　 a b 　'.rtrim.length",
    "'20096120610a20'.from_hex.trim.length",
    "'61200a'.from_hex.rtrim.length",
    """'ada@x'.regexp_replace('([a-z]+)@(.*)', '\2 at \1')""",
    """'abc'.regexp_replace('b', '$')""",
    """'abc'.regexp_replace('(b)', '$1')""",
    """'abc'.regexp_replace('(b)', '[\0]')""",
    """'abc'.regexp_replace('(b)', '\\1')""",
    "'abc'.ends_with('bcd')",
    "from [['a'], [null]] as t(s) select s.ends_with('') as r order by s",
    "from [['a'], [null]] as t(s) select s.to_utf8.substring(0, 2).to_hex as r order by s",
    "'hello'.to_utf8.substring(-3, 2).to_hex",
    "(-9007199254740993).div(2)",
    "1 / 3.0",
    "'10'.to_int + 1",
    "2.5.round(0)",
    "(-2.5).round(0)"
  ).map("edge case" -> _)

  private def compare(connector: ConnectorConfig): Unit =
    val wvlet  = Engine(profileOf(ConnectorConfig(name = "wvlet", `type` = "wvlet")))
    val other  = Engine(profileOf(connector))
    val report =
      try
        val documented =
          for
            section <- StdLibReference.sections
            e       <- section.entries
            example <- e.examples
          yield (e.name, example)
        (documented ++ edgeCases).map { (name, example) =>
          val expected = wvlet.run(StdLibExamples.queryOf(example))
          val actual   = other.run(StdLibExamples.queryOf(example))
          val state    =
            if actual.isLeft then
              "error"
            else if canonical(expected) == canonical(actual) then
              "same"
            else
              "differs"
          List(state, name, example, text(expected), text(actual))
        }
      finally
        wvlet.close()
        other.close()
    write(
      s"target/stdlib-agreement/${connector.name}.tsv",
      report.map(_.map(_.replaceAll("[\\t\\n]", " ")).mkString("\t"))
    )
    info(s"${connector.name}: ${report.groupMapReduce(_.head)(_ => 1)(_ + _)}")

    // An error keeps a query off the engine by itself. A result that differs doesn't
    val found = report.collect {
      case state :: _ :: example :: _ if state != "same" =>
        s"${state}\t${example}"
    }
    val known = s"spec/stdlib-agreement/${connector.name}.tsv"
    val next  = s"target/stdlib-agreement/${connector.name}-known.tsv"
    write(next, found)
    val expected = Files.readString(Paths.get(known)).linesIterator.toList
    val changed  = found.diff(expected).map("+ " + _) ++ expected.diff(found).map("- " + _)
    if changed.nonEmpty then
      fail(
        s"${known} has other results. If they are right, copy ${next}\n${changed.mkString("\n")}"
      )

  end compare

  test("should give the same rows on Trino", Integration) {
    val server = TestTrinoServer().withMemoryPlugin
    try compare(
        ConnectorConfig(
          name = "trino",
          `type` = "trino",
          user = Some("test"),
          password = Some(""),
          host = Some(server.address),
          catalog = Some("memory"),
          schema = Some("main"),
          properties = Map("useSSL" -> false)
        )
      )
    finally server.close()
  }

  test("should give the same rows on Hive", Integration) {
    if HiveTestEnv.address.isEmpty then
      skip(HiveTestEnv.missingMessage)
    compare(HiveTestEnv.connectorConfig)
  }

end StdLibAgreementTest
