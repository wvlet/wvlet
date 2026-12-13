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
package wvlet.lang.oltp

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

/**
  * Replays the `index` traces of the Lean model (`formal/WvletFormal/Oltp/Index.lean`) against an
  * [[IndexedTable]] with one [[SecondaryIndex]]: each transaction of row upserts and deletes must
  * be accepted or rejected as the model decides, and at every version the table and the index read
  * on the store and on a replica must equal the model's.
  */
class OltpIndexConformanceTest extends UniTest:
  import OltpConformance.*

  private val cases = arr(fixture("index"))

  // A row is (indexed value, payload); the index is on the indexed value
  private val table = IndexedTable(
    Bytes("t"),
    Seq(SecondaryIndex(Bytes("x"), row => row.slice(0, 8)))
  )

  private def row(c: Long, p: Long): Bytes = key(c) ++ key(p)

  test("should have traces") {
    (cases.size > 50) shouldBe true
  }

  for r <- 1 to 3 do
    test(s"should maintain the index as the model does with ${r} resolvers") {
      cases.foreach(c => replay(obj(c), r))
    }

  private def replay(c: Map[String, JSONValue], resolvers: Int): Unit =
    val name    = str(c("name"))
    val store   = OltpStore.inMemory(check = Some(Resolver(splits(resolvers), None)))
    val replica = store.newReplica()
    try
      arr(c("txns"))
        .map(obj)
        .zip(arr(c("results")).map(obj))
        .zipWithIndex
        .foreach { case ((t, e), i) =>
          val iso = Isolation.valueOf(str(t("iso")).toUpperCase)
          val txn = store.beginAt(num(t("readVersion")), iso)
          arr(t("ops"))
            .map(obj)
            .foreach { op =>
              op.get("upsert") match
                case Some(v) =>
                  val List(pk, col, payload) = arr(v).map(num)
                  table.upsert(txn, key(pk), row(col, payload))
                case None =>
                  table.delete(txn, key(num(op("delete"))))
            }
          val got =
            try
              Some(txn.commit())
            catch
              case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
                None
          val want =
            if e("accepted") == JSONBoolean(true) then
              Some(num(e("version")))
            else
              None
          if got != want then
            fail(s"${name} (${resolvers} resolvers), transaction ${i}: got ${got}, want ${want}")
        }
      val versions = arr(c("versions")).map(obj)
      replica.waitFor(store.currentVersion) shouldBe true
      versions
        .zipWithIndex
        .foreach { case (want, v) =>
          val wantTable = arr(want("table")).map(x => arr(x).map(num))
          val wantIndex = arr(want("index")).map(x => arr(x).map(num))
          for (where, t) <- Seq("store" -> store.beginAt(v), "replica" -> replica.beginAt(v)) do
            val gotTable =
              table
                .rows(t)
                .map((pk, r) =>
                  List(Bytes.readLong(pk, 0), Bytes.readLong(r, 0), Bytes.readLong(r, 8))
                )
                .toList
            val gotIndex =
              table
                .indexes
                .head
                .entries(t)
                .map((c, pk) => List(Bytes.readLong(c, 0), Bytes.readLong(pk, 0)))
                .toList
            t.rollback()
            if gotTable != wantTable || gotIndex != wantIndex then
              fail(
                s"${name} (${resolvers} resolvers), ${where} at ${v}: got table ${gotTable} " +
                  s"index ${gotIndex}, want table ${wantTable} index ${wantIndex}"
              )
        }
    finally
      replica.close()
      store.close()
    end try

  end replay

end OltpIndexConformanceTest
