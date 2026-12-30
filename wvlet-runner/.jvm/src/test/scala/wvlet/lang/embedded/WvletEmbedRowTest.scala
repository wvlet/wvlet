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

import java.time.LocalDate
import java.time.LocalDateTime
import scala.jdk.CollectionConverters.*
import scala.util.Using

class WvletEmbedRowTest extends UniTest:

  private def withEngine[A](body: WvletEmbed => A): A = Using.resource(WvletEmbed.open())(body)

  private val typed =
    """select
    |  1 as i, 3000000000 as l, 0.5e0 as d, 12.30 as dec, true as b, 'x' as s,
    |  cast('2026-01-31' as date) as day,
    |  cast('2026-01-31 10:15:30.5' as timestamp) as ts,
    |  cast('2026-01-31 10:15:30+09:00' as timestamptz) as tz,
    |  null as n, [1, 2] as xs""".stripMargin

  test("should run the Scala program of the docs") {
    val dir = FileSystem.createTempDirectory("wvlet-embed-row").path
    Using.resource(WvletEmbed.open(WvletEmbedConfig().withDatabase(s"${dir}/mydb"))) { engine =>
      engine.query(
        "from [[1, 'apple', 1.5], [2, 'pear', 2.25]] as t(id, name, price) save to items"
      )
      val rows = engine.query("from items where price > ?", Seq(2)).rows
      rows.map(r =>
        (r.getLong("id"), r.getString("name"), r.getBigDecimal("price").toString)
      ) shouldBe Seq((2L, "pear", "2.25"))
    }
  }

  test("should run the Java programs of the docs") {
    val dir = FileSystem.createTempDirectory("wvlet-embed-java").path
    WvletEmbedJavaUsage.itemsAbove(s"${dir}/mydb", 2.0).asScala.toSeq shouldBe Seq("2 pear 2.25")
    WvletEmbedJavaUsage.withOptions().asScala.toSeq shouldBe Seq("2026-01-31")
  }

  test("should read typed values by column name") {
    withEngine { engine =>
      val result = engine.query(typed)
      val r      = result.rows.head
      r.getInt("i") shouldBe 1
      r.getLong("l") shouldBe 3000000000L
      r.getDouble("d") shouldBe 0.5
      r.getDouble("i") shouldBe 1.0
      r.getDouble("dec") shouldBe 12.3
      r.getBigDecimal("dec") shouldBe java.math.BigDecimal("12.30")
      r.getBigDecimal("l") shouldBe java.math.BigDecimal("3000000000")
      r.getBoolean("b") shouldBe true
      r.getString("s") shouldBe "x"
      r.getString("i") shouldBe "1"
      r.getDate("day") shouldBe LocalDate.of(2026, 1, 31)
      r.getTimestamp("ts") shouldBe LocalDateTime.parse("2026-01-31T10:15:30.5")
      r.getTimestamp("tz") shouldBe LocalDateTime.parse("2026-01-31T01:15:30")
      r.isNull("n") shouldBe true
      r.getString("n") shouldBe null
      r.getDate("n") shouldBe null
      r.get("xs") shouldBe Seq(1L, 2L)
      r.get(0) shouldBe 1L
      r shouldBe engine.openQuery(typed).toResult.rows.head
      WvletEmbedResult.of(result.columns, IndexedSeq(r.toVector)).toJson shouldBe result.toJson
    }
  }

  test("should fail instead of changing a value") {
    withEngine { engine =>
      val r                                         = engine.query(typed).rows.head
      def failure(read: => Any): WvletLangException = intercept[WvletLangException](read)
      failure(r.getInt("l")).getMessage shouldContain "Column 'l' (long) can't be read as an int"
      failure(r.getLong("s")).statusCode shouldBe StatusCode.INVALID_ARGUMENT
      failure(r.getLong("d")).statusCode shouldBe StatusCode.INVALID_ARGUMENT
      failure(r.getBigDecimal("s")).statusCode shouldBe StatusCode.INVALID_ARGUMENT
      failure(r.getDate("s")).statusCode shouldBe StatusCode.INVALID_ARGUMENT
      failure(r.getString("xs")).statusCode shouldBe StatusCode.INVALID_ARGUMENT
      failure(r.getLong("n")).getMessage shouldContain "is NULL in this row"
      failure(r.getLong("nope")).statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
      failure(r.getLong("nope")).getMessage shouldContain "Its columns: i, l, d"
    }
  }

  test("should read the first of the columns with one name") {
    val columns = IndexedSeq(WvletEmbedColumn("a", "int"), WvletEmbedColumn("a", "int"))
    WvletEmbedResult.of(columns, IndexedSeq(IndexedSeq(1L, 2L))).rows.head.getLong("a") shouldBe 1L
  }

  test("should read timestamps with any offset in UTC") {
    val columns = IndexedSeq(WvletEmbedColumn("t", "timestamp"))
    for (text, utc) <- Seq(
        "2026-01-31 10:15:30"            -> "2026-01-31T10:15:30",
        "2026-01-31 10:15:30.123456"     -> "2026-01-31T10:15:30.123456",
        "2026-01-31 10:15:30+00"         -> "2026-01-31T10:15:30",
        "2026-01-31 10:15:30.5+05:30"    -> "2026-01-31T04:45:30.5",
        "2026-01-31 10:15:30.000 UTC"    -> "2026-01-31T10:15:30",
        "2026-01-31 10:15:30 Asia/Tokyo" -> "2026-01-31T01:15:30",
        "10000-01-01 00:00:00"           -> "+10000-01-01T00:00:00",
        "2026-01-31 10:15:30-08:00"      -> "2026-01-31T18:15:30"
      )
    do
      val row = WvletEmbedResult.of(columns, IndexedSeq(IndexedSeq(text))).rows.head
      row.getTimestamp("t") shouldBe LocalDateTime.parse(utc)
  }

  private def rowOf(cells: (String, String, Any)*): WvletEmbedRow =
    WvletEmbedResult
      .of(
        cells.map((n, t, _) => WvletEmbedColumn(n, t)).toIndexedSeq,
        IndexedSeq(cells.map(_._3).toIndexedSeq)
      )
      .rows
      .head

  test("should read numbers that a connector returns as text") {
    val r = rowOf(
      ("n", "long", "9223372036854775807"),
      ("d", "double", "0.5"),
      ("b", "boolean", "true"),
      ("whole", "decimal[20,0]", "42"),
      ("cents", "decimal[4,2]", "0.25")
    )
    r.getLong("n") shouldBe Long.MaxValue
    r.getDouble("d") shouldBe 0.5
    r.getBoolean("b") shouldBe true
    r.getInt("whole") shouldBe 42
    intercept[WvletLangException](r.getLong("cents")).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
  }

  test("should fail with a status code for a malformed value") {
    val r = rowOf(("d", "date", "soon"), ("t", "timestamp", "soon"), ("y", "date", "10000-01-01"))
    intercept[WvletLangException](r.getDate("d")).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](r.getTimestamp("t")).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    r.getDate("y") shouldBe LocalDate.of(10000, 1, 1)
  }

  test("should serialize a result") {
    val result = withEngine(_.query(typed))
    val bytes  = java.io.ByteArrayOutputStream()
    java.io.ObjectOutputStream(bytes).writeObject(result)
    val in   = java.io.ObjectInputStream(java.io.ByteArrayInputStream(bytes.toByteArray))
    val copy = in.readObject().asInstanceOf[WvletEmbedResult]
    copy shouldBe result
    copy.rows.head.getLong("l") shouldBe 3000000000L
  }

end WvletEmbedRowTest
