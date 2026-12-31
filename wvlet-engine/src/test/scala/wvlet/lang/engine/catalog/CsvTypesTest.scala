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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.vector.PType
import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

import scala.util.Random

/** CSV files read by uni's parser, and the types of their columns */
class CsvTypesTest extends UniTest:

  private def source(text: String, path: String = "x.csv") = CsvSource(
    "x",
    path,
    Some(text.getBytes("UTF-8"))
  )

  private def columns(text: String, path: String = "x.csv"): List[(String, PType)] =
    source(text, path).schema.fields.map(f => f.name -> f.ptype).toList

  private def rows(text: String, path: String = "x.csv"): List[List[Any]] =
    val s = source(text, path)
    s.scan(ScanSpec())
      .toList
      .flatMap(b =>
        (0 until b.size).map(i => (0 until b.numColumns).map(c => b.column(c).get(i)).toList)
      )

  private def typed(s: String): Any =
    val b = s.getBytes("UTF-8")
    CsvCell.valueOf(b, 0, b.length)

  test("infer column types") {
    columns("n,s,d,b,m,e\n16,ab,1.5,true,1,\n,,-.5,FALSE,false,\n") shouldBe
      List(
        "n" -> PType.Int64,
        "s" -> PType.Str,
        "d" -> PType.Float64,
        "b" -> PType.Bool,
        "m" -> PType.AnyT,
        "e" -> PType.Str
      )
    columns("a\n123456789012345678\n") shouldBe List("a" -> PType.Int64)
    columns("a\n1234567890123456789\n") shouldBe List("a" -> PType.Str)
  }

  test("keep the text of a string column's values") {
    rows("a\n007\n1.50\nTRUE\nx\n") shouldBe
      List(List("007"), List("1.50"), List("TRUE"), List("x"))
  }

  test("read quoted values, short rows, and repeated names") {
    rows("a,b\n\"x,\"\"y\"\"\",\"1\"\n2\n") shouldBe List(List("x,\"y\"", 1L), List("2", null))
    columns("a,a\n1,x\n") shouldBe List("a" -> PType.Str, "a" -> PType.Str)
    rows("a\tb\n\"1\t2\"\t3\n", "x.tsv") shouldBe List(List("1\t2", 3L))
  }

  test("read a file as tab-separated by its extension, not by a folder's name") {
    val expected = List("a" -> PType.Int64, "b" -> PType.Int64)
    columns("a,b\n1,2\n", "x.tsv.d/o.csv") shouldBe expected
    columns("a,b\n1,2\n", "https://example.com/o.csv?from=x.tsv") shouldBe expected
    columns("a\tb\n1\t2\n", "o.TSV") shouldBe expected
    columns("a\tb\n1\t2\n", "https://example.com/o.tsv?v=1") shouldBe expected
    CsvLayout.delimiterOf("o.tsv.gz") shouldBe '\t'.toByte
  }

  test("skip blank lines and a byte order mark") {
    columns("﻿\na,b\n\n1,2\n\n") shouldBe List("a" -> PType.Int64, "b" -> PType.Int64)
    rows("a,b\n1,2\n\n\"\"\n3,4\n") shouldBe List(List(1L, 2L), List(3L, 4L))
  }

  test("read a blank line of a file with one column as a null, as DuckDB does") {
    val withNulls = List(List(1L), List(null), List(null), List(2L), List(null))
    rows("\na\n1\n\n\"\"\n2\n\n") shouldBe withNulls
    rows("a\r\n1\r\n\r\n\"\"\r\n2\r\n\r\n") shouldBe withNulls
    rows("a\n\n") shouldBe List(List(null))
    rows("a\n") shouldBe Nil
  }

  test("read malformed quoting as text, as DuckDB does") {
    rows("a,b\n1\"2\"3,x\n") shouldBe List(List("1\"2\"3", "x"))
    rows("a,b\n\"x\"y,1\n") shouldBe List(List("\"x\"y", 1L))
    // An unclosed quote ends at the line break, and the next line is a row
    rows("a,b\n\"open,1\n2,3\n") shouldBe List(List("\"open", 1L), List("2", 3L))
    columns("a,b\n\"open,1\n2,3\n") shouldBe List("a" -> PType.Str, "b" -> PType.Int64)
  }

  test("type cells as the regular expressions do") {
    def expected(s: String): Any =
      if s.isEmpty then
        null
      else if s.matches("-?\\d{1,18}") then
        s.toLong
      else if s.matches("-?(\\d+\\.\\d*|\\.\\d+)([eE][-+]?\\d+)?") then
        s.toDouble
      else if s.equalsIgnoreCase("true") then
        true
      else if s.equalsIgnoreCase("false") then
        false
      else
        s
    val random = Random(42)
    val parts  = IndexedSeq(
      "-",
      "0",
      "7",
      "9",
      ".",
      "e",
      "E",
      "+",
      "t",
      "rue",
      "F",
      "alse",
      "ſ",
      "x",
      " ",
      "١"
    )
    for _ <- 0 until 100000 do
      val s = Seq.fill(random.nextInt(8))(parts(random.nextInt(parts.size))).mkString
      typed(s) shouldBe expected(s)
    typed("1" * 18) shouldBe expected("1" * 18)
    typed("1" * 19) shouldBe expected("1" * 19)
  }

  test("type a file without building its rows, as the run does") {
    val dir = IO.path(s"target/csv-types-test/${System.nanoTime()}")
    IO.createDirectoryIfNotExists(dir)
    val file = dir.resolve("large.csv").posixPath
    val body = Iterator.tabulate(100000)(i => s"${i},name${i},${i % 2 == 0}\n").mkString
    IO.writeString(IO.path(file), s"n,s,b\n${body}last,x,1\n")
    CsvTypes.ofFile(file).toList shouldBe
      CsvSource("large", file).schema.fields.map(f => f.name -> f.ptype).toList
    // Written just now, so its modified time may not tell a rewrite
    CsvLayoutCache.contains(file) shouldBe false
  }

  test("should keep the layouts of the last text files, each for one version of its file") {
    def check[A](cache: TextLayoutCache[A], first: String, second: String): Unit =
      val written = System.currentTimeMillis() - 60000
      var reads   = 0
      def layout(path: String, text: String, lastModified: Long): A =
        val bytes = text.getBytes("UTF-8")
        cache.getOrElseUpdate(path, FileVersion(bytes.length, lastModified)) {
          reads += 1
          TextInput.ofBytes(bytes)
        }
      def path(i: Int) = s"/layout-cache-test/${i}"
      val a            = layout(path(0), first, written)
      layout(path(0), first, written) shouldBe a
      reads shouldBe 1
      // Rewritten with as many bytes
      layout(path(0), second, written + 1) shouldNotBe a
      reads shouldBe 2
      // Written just now, so another write may get the same time
      layout(path(1), first, System.currentTimeMillis())
      cache.contains(path(1)) shouldBe false
      (2 to 65).foreach(i => layout(path(i), first, written))
      cache.contains(path(0)) shouldBe false
      cache.contains(path(2)) shouldBe true

    check(CsvLayoutCache, "a,b\n1,2\n", "a,b\n1,x\n")
    check(JsonLayoutCache, "{\"a\":1}\n{\"a\":2}\n", "{\"b\":1}\n{\"b\":2}\n")
  }

end CsvTypesTest
