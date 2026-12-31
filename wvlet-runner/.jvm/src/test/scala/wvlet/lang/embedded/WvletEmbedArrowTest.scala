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

import wvlet.lang.api.WvletLangException
import wvlet.lang.runner.DecodedRows
import wvlet.lang.runner.ResultArrow
import wvlet.uni.test.UniTest

class WvletEmbedArrowTest extends UniTest:

  private def arrow(engine: WvletEmbed, query: String): Seq[DecodedRows] =
    val out = Seq.newBuilder[DecodedRows]
    engine.queryArrow(query) { (stream, n) =>
      val d = ResultArrow.decode(stream)
      d.rows.size.toLong shouldBe n
      out += d
    }
    out.result()

  private def withEngine[A](body: WvletEmbed => A): A =
    val engine = WvletEmbed.open()
    try body(engine)
    finally engine.close()

  test("should return the columns and rows that query returns") {
    withEngine { engine =>
      val q =
        """from [[1, 'a', 1.50, true], [null, '日本語', 2.25, null]] as t(id, name, price, ok)
          |select id, name, price, ok, '2026-12-22'::date as d, [1, 2] as xs""".stripMargin
      val expected = engine.query(q)
      val decoded  = arrow(engine, q)
      decoded.size shouldBe 1
      decoded.head.columns.map(_.name) shouldBe expected.columns.map(_.name)
      decoded.head.columns.map(_.typeName) shouldBe
        IndexedSeq("int", "string", "decimal(3,2)", "boolean", "date", "array(int)")
      decoded.head.rows.map(_.map(String.valueOf)) shouldBe expected.rows.map(_.map(String.valueOf))
    }
  }

  test("should return the schema of an empty result, and no columns without a query") {
    withEngine { engine =>
      val empty = arrow(engine, "from [[1]] as t(id) where id > 1")
      empty.map(d => d.columns.map(_.name) -> d.rows.size) shouldBe Seq(IndexedSeq("id") -> 0)
      arrow(engine, "model m = { from [[1]] as t(id) }").map(_.columns.size) shouldBe Seq(0)
      arrow(engine, "from m").flatMap(_.rows) shouldBe Seq(IndexedSeq(1L))
    }
  }

  test("should return the rows with the option of a streaming cursor") {
    withEngine { engine =>
      for q <- Seq("from [[1], [2]] as t(id)", "from [[1]] as t(id) where id > 1") do
        val out = Seq.newBuilder[DecodedRows]
        engine.queryArrow(q, WvletQueryOptions(stream = true))((s, _) =>
          out += ResultArrow.decode(s)
        )
        out.result() shouldBe arrow(engine, q)
    }
  }

  test("should return the rows of a query with a test") {
    withEngine { engine =>
      arrow(engine, "from [[1], [2]] as t(id)\ntest _.size should be 2").flatMap(_.rows) shouldBe
        Seq(IndexedSeq(1L), IndexedSeq(2L))
    }
  }

  test("should return times as text, and dates of a query with a test") {
    withEngine { engine =>
      val out = Seq.newBuilder[DecodedRows]
      engine.queryArrow("SELECT time '12:34:56' AS t", QueryLanguage.Sql)((s, _) =>
        out += ResultArrow.decode(s)
      )
      out.result().flatMap(_.rows) shouldBe Seq(IndexedSeq("12:34:56"))
      arrow(engine, "select '2026-12-22'::date as d\ntest _.size should be 1").flatMap(
        _.rows
      ) shouldBe Seq(IndexedSeq("2026-12-22"))
    }
  }

  test("should fail as query does, and stop when the reader fails") {
    withEngine { engine =>
      intercept[WvletLangException](arrow(engine, "from no_such_table"))
      intercept[IllegalStateException] {
        engine.queryArrow("from [[1]] as t(id)")((_, _) => throw IllegalStateException("stop"))
      }
      arrow(engine, "from [[1]] as t(id)").flatMap(_.rows) shouldBe Seq(IndexedSeq(1L))
    }
  }

end WvletEmbedArrowTest
