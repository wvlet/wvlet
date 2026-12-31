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

import wvlet.lang.engine.vector.*
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

/** How the values of each type are written to JSON and CSV files */
class DataFileTextTest extends UniTest:
  private val ten = 36000000000L

  private def written(ext: String, columns: (String, PType, Any)*): String =
    val path   = s"target/data-file-text/${System.nanoTime()}.${ext}"
    val schema = Schema(columns.map((n, t, _) => Field(n, t)).toIndexedSeq)
    val vecs   = columns.map((_, t, v) => Vec.fromValues(t, Seq(v))).toArray
    DataFileWriter.write(path, schema, Seq(Batch(vecs, 1)))
    FileSystem.readString(path)

  test("should write a TIME as a time") {
    val columns = Seq[(String, PType, Any)](
      ("t", PType.TimeT, ten),
      ("l", PType.ListT(PType.TimeT), Seq(ten)),
      ("m", PType.MapT(PType.TimeT, PType.Str), Map(ten -> "x"))
    )
    written("jsonl", columns*) shouldBe
      """{"t":"10:00:00","l":["10:00:00"],"m":{"10:00:00":"x"}}""" + "\n"
    written("csv", columns*) shouldBe
      "t,l,m\n10:00:00,\"[\"\"10:00:00\"\"]\",\"{\"\"10:00:00\"\":\"\"x\"\"}\"\n"
  }

  test("should write an infinite date as DuckDB does") {
    val columns = Seq[(String, PType, Any)](
      ("d", PType.Date, Int.MaxValue),
      ("ts", PType.Timestamp, Long.MaxValue)
    )
    written("jsonl", columns*) shouldBe """{"d":"infinity","ts":"infinity"}""" + "\n"
    written("csv", columns*) shouldBe "d,ts\ninfinity,infinity\n"
  }

  test("should write integers without a fraction, and whole doubles with one") {
    written(
      "jsonl",
      ("i", PType.Int32, 1),
      ("l", PType.ListT(PType.Int32), Seq(1)),
      ("b", PType.Int64, 2L),
      ("d", PType.Float64, 1.0)
    ) shouldBe """{"i":1,"l":[1],"b":2,"d":1.0}""" + "\n"
    // A cast of a list of any type leaves the elements as they were
    val mixed = Seq[(String, PType, Any)](
      ("l", PType.ListT(PType.Int32), Seq(1L)),
      ("m", PType.MapT(PType.Int64, PType.Int32), Map(1 -> 2L))
    )
    written("jsonl", mixed*) shouldBe """{"l":[1],"m":{"1":2}}""" + "\n"
    val any = Seq[(String, PType, Any)](("a", PType.AnyT, 1), ("l", PType.AnyT, Seq(1, "x")))
    written("jsonl", any*) shouldBe """{"a":1,"l":[1,"x"]}""" + "\n"
    written("csv", any*) shouldBe "a,l\n1,\"[1,\"\"x\"\"]\"\n"
  }

end DataFileTextTest
