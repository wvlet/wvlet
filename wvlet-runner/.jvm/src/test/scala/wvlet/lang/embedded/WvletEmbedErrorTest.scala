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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

class WvletEmbedErrorTest extends UniTest:

  private def withFiles[A](files: (String, String)*)(body: WvletEmbed => A): A =
    val dir = FileSystem.createTempDirectory("wvlet-errors")
    files.foreach((name, text) => FileSystem.writeString(dir / name, text))
    val engine = WvletEmbed.open(dir.path)
    try body(engine)
    finally engine.close()

  private def fails(engine: WvletEmbed, query: String): (StatusCode, String) =
    val e = intercept[WvletLangException](engine.query(query))
    e.statusCode -> e.getMessage

  test("should report missing and broken files with a status code") {
    withFiles("bad.parquet" -> "not a Parquet file", "bad.json" -> """{"a": 1""") { engine =>
      for f <- Seq("none.parquet", "none.csv", "none.json") do
        val (code, message) = fails(engine, s"from '${f}'")
        code shouldBe StatusCode.FILE_NOT_FOUND
        message shouldContain f
      for f <- Seq("bad.parquet", "bad.json") do
        val (code, message) = fails(engine, s"from '${f}'")
        code shouldBe StatusCode.INVALID_ARGUMENT
        message shouldContain s"Could not read the columns of"
        message shouldContain f
    }
  }

  test("should read JSON files under the base folder") {
    withFiles("a.json" -> """{"a": 1}""") { engine =>
      engine.query("from 'a.json'").rows shouldBe Seq(IndexedSeq(1L))
    }
  }

  test("should fail numbers past their type instead of wrapping") {
    withFiles() { engine =>
      val big = "from [[9223372036854775807, 1], [9223372036854775807, 2]] as t(a, b)"
      for q <- Seq(
          s"${big} select a + 1 as x",
          s"${big} agg a.sum as x",
          s"${big} select a.sum over (order by b) as x",
          s"${big} select a.sum over (order by b rows [-1, 0]) as x",
          "from [[-9223372036854775807]] as t(a) select abs(a - 1) as x"
        )
      do
        val (code, message) = fails(engine, q)
        code shouldBe StatusCode.INVALID_ARGUMENT
        message shouldContain "out of the range of its type"
    }
  }

  test("should name what the engine doesn't support, and where to run it") {
    withFiles("a.xyz" -> "1") { engine =>
      val (code, message) = fails(engine, "from range(1, 5)")
      code shouldBe StatusCode.NOT_IMPLEMENTED
      message shouldContain "the table function range"
      message shouldContain "-t duckdb"
      fails(engine, "from 'a.xyz'")._2 shouldContain "reads Parquet, CSV, TSV, and JSON"
      fails(engine, """execute sql"create index i on t(a)" """)._2 shouldContain "-t duckdb"
    }
  }

  test("should report an invalid regular expression") {
    withFiles() { engine =>
      val (code, message) = fails(engine, "from [['a']] as t(a) select a.regexp_like('(') as x")
      code shouldBe StatusCode.INVALID_ARGUMENT
      message shouldContain "Invalid regular expression '('"
    }
  }

  test("should cast text to a time") {
    withFiles() { engine =>
      engine.query("select '12:34:56'::time as x").rows shouldBe Seq(IndexedSeq("12:34:56"))
    }
  }

end WvletEmbedErrorTest
