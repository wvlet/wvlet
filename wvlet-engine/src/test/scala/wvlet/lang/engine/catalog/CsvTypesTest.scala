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

import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

import scala.util.Random

/** The types-only scan of a CSV file and the run's inference must agree on every file */
class CsvTypesTest extends UniTest:

  private def check(bytes: Array[Byte], delimiter: Char = ','): Unit =
    val path =
      if delimiter == '\t' then
        "x.tsv"
      else
        "x.csv"
    val run = CsvSource("x", path, Some(bytes)).schema.fields.map(f => f.name -> f.ptype).toList
    for chunkSize <- Seq(1, 3, 1024) do
      val scanned = CsvTypes.of(bytes, delimiter, chunkSize).toList
      if scanned != run then
        fail(s"chunks of ${chunkSize}: ${scanned}, run: ${run}, file: ${String(bytes, "UTF-8")}")

  private def check(text: String): Unit = check(text.getBytes("UTF-8"))

  test("agree on edge cases") {
    Seq(
      "",
      "\n",
      "a",
      "a\n",
      "a,b",
      "a,b\r\n1,2\r\n",
      "a\r1\r\r2",
      "a\n\n1\n\"\"\n",
      "\n1\n",
      "a,b\n1\n2,x,3\n",
      "a,a\n1,x\n",
      "a,a\n1,\n",
      "a\n\"1\"\"2\"\n",
      "a\n\"x\ny\",1\n",
      "a\n1\"2\"3",
      "a\n\"open",
      "a\n\"1\"",
      "a\n\"\"\"\"",
      "a,b\n,",
      "a\n\"\"",
      "a\nfalſe\n",
      "a\nTRUE\nfalse\n",
      "a\ntrue\n1\n",
      "a\n123456789012345678\n",
      "a\n1234567890123456789\n",
      "a\n-\n",
      "a\n.\n",
      "a\n-.5\n5.\n",
      "a\n5.\n6.0\n",
      "a\n5.\ntrue\n1.5\n",
      "a\n1.5e3\n",
      "a\n1e3\n",
      "a\n1.2.3\n",
      "a\n+1\n",
      "a\n 1\n",
      "a\n١\n",
      "﻿a,あ\n1,い\n"
    ).foreach(check(_))
    check(Array[Byte]('a', '\n', 0xe3.toByte, '\n', '1', '\n', 0xff.toByte, ',', '2'))
    // A quote inside a multi-byte character, which the run decodes before it drops the quote
    for text <- Seq("\u00e3\"\u0081\u0082\"\n1\n", "a\nfals\u00c5\"\u00bf\"e\n") do
      check(text.getBytes("ISO-8859-1"))
    check("\"\u3042\"\u3044\n\"fal\u017f\"e\n".getBytes("UTF-8"))
    check("a,b\tc\n1\t2\n".getBytes("UTF-8"), '\t')
  }

  test("agree on random files") {
    val random = Random(42)
    val cells  = IndexedSeq(
      "1",
      "-20",
      "1.5",
      "-.5",
      "5.",
      "1.5e3",
      "true",
      "False",
      "",
      "",
      "\"\"",
      "\"7\"",
      "ab",
      "\"a,b\"",
      "\"a\r\nb\"",
      "\"q\"\"q\"",
      "falſe",
      "あ",
      "1234567890123456789",
      "-",
      "\"",
      "x\"y"
    )
    val ends = IndexedSeq("\n", "\r\n", "\r", "\n\n")
    for _ <- 0 until 3000 do
      // Few kinds of values in a file, so that a column isn't always a string
      val kinds   = IndexedSeq.fill(1 + random.nextInt(4))(cells(random.nextInt(cells.size)))
      val columns = 1 + random.nextInt(4)
      val header  = Seq.fill(columns)(('a' + random.nextInt(4)).toChar.toString).mkString(",")
      val rows    =
        Seq.fill(random.nextInt(8)) {
          Seq
            .fill((columns + random.nextInt(3) - 1).max(1))(kinds(random.nextInt(kinds.size)))
            .mkString(",") + ends(random.nextInt(ends.size))
        }
      val text = s"${header}\n${rows.mkString}"
      check(text.take(text.length - random.nextInt(2)))
  }

  test("read a file larger than a chunk") {
    val dir = IO.path(s"target/csv-types-test/${System.nanoTime()}")
    IO.createDirectoryIfNotExists(dir)
    val file = dir.resolve("large.csv").posixPath
    val rows = Iterator.tabulate(100000)(i => s"${i},name${i}\n").mkString
    IO.writeString(IO.path(file), s"n,s\n${rows}last,x\n")
    CsvTypes.ofFile(file).toList shouldBe
      CsvSource("large", file).schema.fields.map(f => f.name -> f.ptype).toList
    // Written just now, so its modified time may not tell a rewrite
    CsvTypesCache.contains(file) shouldBe false
  }

end CsvTypesTest
