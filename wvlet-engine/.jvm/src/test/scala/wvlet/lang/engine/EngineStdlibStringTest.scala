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

import wvlet.uni.test.UniTest

/** Stdlib string functions on the engine match DuckDB, NULLs and edges included */
class EngineStdlibStringTest extends UniTest:
  private val conformance     = EngineConformance(".", Nil, _ => ())
  override def afterAll: Unit = conformance.close()

  private def check(query: String): Unit =
    val r = conformance.compareQuery(query)
    if r.message.startsWith("skipped") || !r.matched then
      fail(s"${r.message}\n${query}")

  test("translate maps, removes, and keeps characters as DuckDB") {
    check(
      "from [['abcabc', 'abc', 'x'], ['abc', 'aa', 'xy'], ['日本', '日', '月'], ['abc', '', 'x'], " +
        "[null, 'a', 'b'], ['abc', null, 'b']] as t(s, f, r)\nselect s, s.translate(f, r) as v"
    )
  }

  test("octet_length counts UTF-8 bytes as DuckDB") {
    check(
      "from [['abc'], [''], ['日本'], ['é'], [null]] as t(s)\nselect s, s.octet_length as n, s.length as c"
    )
  }

  test("normalize returns NFC as DuckDB") {
    check("from [['e' + 'x'], ['abc'], [''], [null]] as t(s)\n" + "select s, s.normalize as n")
    // An e and a combining accent, which become one character
    val decomposed = "nfc_normalize(concat('e', chr(769)))"
    conformance.assertSqlMatches(s"select ${decomposed} as n, length(${decomposed}) as c")
  }

  test("regexp_extract_all returns every match as DuckDB") {
    check(
      "from [['a1b22c'], [''], ['abc'], [null]] as t(s)\n" +
        "select s, s.regexp_extract_all('\\d+') as d, s.regexp_extract_all('([a-z])(\\d+)', 2) as g, " +
        "s.regexp_extract_all('x*') as e, s.regexp_extract_all('(x)?b', 1) as m"
    )
  }

  test("regexp_extract returns NULL on no match as DuckDB") {
    val q =
      "from [['a1b22'], ['abc'], [''], [null]] as t(s)\n" +
        "select s, s.regexp_extract('\\d+') as d, s.regexp_extract('([a-z])(\\d+)', 2) as g, " +
        "s.regexp_extract('x*') as e, s.regexp_extract('(a)|b', 1) as p, " +
        "s.regexp_extract('\\d+') is null as none"
    check(q)
  }

  test("regexp_extract takes a string literal as the text") {
    check("from [[1]] as t(i)\nselect 'a1b22'.regexp_extract('[0-9]+') as v")
  }

  test("format fills %s and %% as DuckDB, with NULL in giving NULL") {
    check(
      "from [['a', 'b'], ['日本', ''], [null, 'x'], ['c', null]] as p(a, b)\n" +
        "select a, b, '%s:%s'.format(a, b) as k, '%s'.format(a) as one, '100%% %s'.format(b) as pct, " +
        "'[%s|%s|%s|%s|%s]'.format(a, b, a, b, a) as five, '%s'.format(true) as t"
    )
  }

  test("format formats integers with %d as DuckDB") {
    check(
      "from [[42], [-42], [0], [7], [null]] as p(i)\n" +
        "select i, '%d'.format(i) as d, '%5d|'.format(i) as w, '%05d'.format(i) as z, " +
        "'%-5d|'.format(i) as l, '%+d'.format(i) as p, '%+06d'.format(i) as pz, " +
        "'%d'.format(i.to_long * 1000000000000) as g, '%s=%d'.format('x', i) as m"
    )
  }

  test("format formats doubles with %f as DuckDB") {
    check(
      "from [['0.125'], ['2.675'], ['-0.001'], ['-0.0'], ['0'], ['1e20'], ['2.5'], ['1e-7'], [null]] as p(s)\n" +
        "select s, s.to_double as d\n" +
        "select s, '%f'.format(d) as f, '%.2f'.format(d) as two, '%.0f'.format(d) as zero, " +
        "'%10.2f|'.format(d) as w, '%-10.1f|'.format(d) as l, '%+.3f'.format(d) as p, '%.20f'.format(d) as long"
    )
    check(
      "from [['0.125'], ['-2.675'], ['0'], ['12345.6']] as p(s)\nselect '%08.2f'.format(s.to_double) as z"
    )
  }

  test("format pads %s as DuckDB") {
    check(
      "from [['a'], ['日本'], ['longer than it'], [''], [null]] as p(s)\n" +
        "select '%10s|'.format(s) as r, '%-10s|'.format(s) as l, '%6s'.format(true) as b"
    )
  }

  test("format reads the template from a column as DuckDB") {
    check(
      "from [['%d', 1], ['<%04d>', 2], [null, 3], ['%%', 4]] as p(f, i)\nselect f.format(i) as v"
    )
  }

  test("format of decimals agrees with DuckDB when no digit is rounded away") {
    check(
      "select '%.2f'.format(3.14) as a, '%.5f'.format(3.14159) as b, '%.2f'.format(3.14159) as c"
    )
  }

  test("split and split_part match DuckDB, also for an empty separator") {
    check(
      "from [['a,b,,c,'], [''], ['abc'], [','], ['\ud83d\ude00a'], ['a.b'], [null]] as t(s)\n" +
        "select s, s.split(',') as c, s.split('') as e, " + "s.split('.') as d, " +
        (1 to 3)
          .map(i =>
            s"""sql"split_part(s, '', ${i})" as p${i}, sql"split_part(s, ',', ${i})" as q${i}"""
          )
          .mkString(", ")
    )
  }

  test("regexp_split keeps empty strings as DuckDB") {
    check(
      "from [['a,b,,c,'], [''], ['abc'], [',a'], [null]] as t(s)\n" +
        "select s, s.regexp_split(',') as c, s.regexp_split('') as e, s.regexp_split(',?b') as b"
    )
  }

  test("url_encode and url_decode match DuckDB") {
    check(
      "from [['a b+c~*-_.!/?é%'], [''], ['日本'], [null]] as t(s)\n" +
        "select s, s.url_encode as e, s.url_encode.url_decode as r"
    )
    check(
      "from [['a+b%20c%2b%E6%97%A5'], ['%zz'], ['%4'], ['100%'], [null]] as t(s)\nselect s, s.url_decode as d"
    )
  }

  test("hamming_distance and jaro_winkler_similarity match DuckDB") {
    check(
      "from [['abc', 'abd'], ['karolin', 'kathrin'], ['日本', '月本'], ['日本', '日a'], ['é', 'e'], ['a', 'a'], [null, 'a']] as t(a, b)\n" +
        "select a, b, a.hamming_distance(b) as h"
    )
    check(
      "from [['martha', 'marhta'], ['dixon', 'dicksonx'], ['abc', 'abc'], ['ab', 'ba'], ['', ''], " +
        "['a', ''], ['a', 'a'], ['a', 'b'], ['日本語', '日本人'], ['é', 'e'], ['Hello', 'hello'], ['crate', 'trace'], " +
        "['dwayne', 'duane'], [null, 'a']] as t(a, b)\n" +
        "select a, b, a.jaro_winkler_similarity(b) as j"
    )
  }

end EngineStdlibStringTest
