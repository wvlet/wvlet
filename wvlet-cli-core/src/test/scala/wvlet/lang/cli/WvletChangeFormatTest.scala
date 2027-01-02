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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import scala.collection.immutable.ListMap

/** `wvlet store changes --format`: flat JSON lines and Debezium-style envelopes */
class WvletChangeFormatTest extends UniTest:
  private def row(id: Long, v: String, change: String, version: Any = 7L) = ListMap[String, Any](
    "id"          -> id,
    "v"           -> v,
    "_change"     -> change,
    "_version"    -> version,
    "_tx_ordinal" -> 0L,
    "_tx_id"      -> "tx1",
    "_author"     -> "alice",
    "_time"       -> "2026-12-16 10:00:00.123+00"
  )

  private val rows = Seq(
    row(1, "a", "insert"),
    row(2, "b", "delete"),
    row(3, "c", "update_before"),
    row(3, "d", "update_after")
  )

  test("should wrap each change in a Debezium envelope and pair an update's two rows") {
    val es = WvletChangeFormat.debezium("db", "orders", rows)
    es.map(_("op")) shouldBe Seq("c", "d", "u")
    es(0)("before") shouldBe null
    es(0)("after") shouldBe ListMap("id" -> 1L, "v" -> "a")
    es(1)("before") shouldBe ListMap("id" -> 2L, "v" -> "b")
    es(1)("after") shouldBe null
    es(2)("before") shouldBe ListMap("id" -> 3L, "v" -> "c")
    es(2)("after") shouldBe ListMap("id" -> 3L, "v" -> "d")
    // 2026-12-16T10:00:00.123Z
    es(2)("ts_ms") shouldBe 1797415200123L
    es(2)("source") shouldBe
      ListMap(
        "db"         -> "db",
        "table"      -> "orders",
        "version"    -> 7L,
        "tx_ordinal" -> 0L,
        "tx_id"      -> "tx1",
        "author"     -> "alice",
        "ts_ms"      -> 1797415200123L
      )
  }

  test("should write an unpaired update row as a delete or an insert") {
    WvletChangeFormat
      .debezium(
        "db",
        "t",
        Seq(
          row(1, "a", "update_before"),
          row(2, "b", "insert"),
          row(1, "c", "update_after"),
          // An after row of another transaction never pairs
          row(3, "c", "update_before"),
          row(3, "d", "update_after", version = 8L)
        )
      )
      .map(_("op")) shouldBe Seq("d", "c", "c", "d", "c")
  }

  test("should write one JSON object per line in either format") {
    val flat = WvletChangeFormat.lines(WvletChangeFormat.Jsonl, "db", "orders", rows)
    flat.size shouldBe 4
    flat.head shouldContain "\"_change\":\"insert\""
    val env = WvletChangeFormat.lines(WvletChangeFormat.Debezium, "db", "orders", rows)
    env.size shouldBe 3
    env.head shouldContain "\"op\":\"c\""
    env.head shouldContain "\"before\":null"
    env.last shouldContain "\"after\":{\"id\":3,\"v\":\"d\"}"
  }

  test("should refuse changes that aren't row changes, such as a workspace's") {
    intercept[WvletLangException](
      WvletChangeFormat.debezium("db", "docs", Seq(row(1, "a", "modify")))
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should name the formats it writes") {
    WvletChangeFormat.of("Debezium") shouldBe WvletChangeFormat.Debezium
    intercept[WvletLangException](WvletChangeFormat.of("avro")).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
  }

end WvletChangeFormatTest
