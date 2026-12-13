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

import wvlet.uni.test.UniTest

class IndexedTableTest extends UniTest:
  private val byCity = SecondaryIndex(Bytes("i/city/"), row => Bytes(row.utf8.split(",")(0)))
  private val users  = IndexedTable(Bytes("t/users/"), Seq(byCity))

  test("should escape index values so order and prefixes are kept") {
    val values = Seq(
      Bytes.empty,
      Bytes(Array[Byte](0)),
      Bytes(Array[Byte](0, 0)),
      Bytes(Array[Byte](0, 1)),
      Bytes(Array[Byte](1)),
      Bytes(Array[Byte](0xff.toByte))
    )
    values.map(SecondaryIndex.escape).sorted shouldBe values.map(SecondaryIndex.escape)
    values.foreach { v =>
      SecondaryIndex.unescape(SecondaryIndex.escape(v) ++ Bytes("pk"), 0) shouldBe
        (v, SecondaryIndex.escape(v).length)
    }
  }

  test("should keep index entries in step with row changes") {
    val store = OltpStore.inMemory()
    val t1    = store.begin()
    users.upsert(t1, Bytes("u1"), Bytes("tokyo,alice"))
    users.upsert(t1, Bytes("u2"), Bytes("osaka,bob"))
    users.upsert(t1, Bytes("u3"), Bytes("tokyo,carol"))
    t1.commit()
    val t2 = store.begin()
    byCity.lookup(t2, Bytes("tokyo")).map(_.utf8) shouldBe Seq("u1", "u3")
    users.upsert(t2, Bytes("u1"), Bytes("osaka,alice"))
    users.delete(t2, Bytes("u3"))
    t2.commit()
    val t3 = store.begin()
    byCity.lookup(t3, Bytes("tokyo")) shouldBe Seq.empty
    byCity.lookup(t3, Bytes("osaka")).map(_.utf8) shouldBe Seq("u1", "u2")
    byCity.entries(t3).map((c, pk) => s"${c.utf8}:${pk.utf8}") shouldBe Seq("osaka:u1", "osaka:u2")
    users.rows(t3).map(_._1.utf8) shouldBe Seq("u1", "u2")
    t3.rollback()
    store.close()
  }

  test("should write rows of a table without indexes blindly") {
    val plain = IndexedTable(Bytes("t/plain/"), Nil)
    val store = OltpStore.inMemory()
    val t1    = store.begin()
    val t2    = store.begin()
    plain.upsert(t2, Bytes("k"), Bytes("from t2"))
    t2.commit()
    // t1 read nothing, so t2's commit of the same row doesn't conflict with it
    plain.upsert(t1, Bytes("k"), Bytes("from t1"))
    plain.delete(t1, Bytes("other"))
    t1.commit()
    val t3 = store.begin()
    plain.get(t3, Bytes("k")).map(_.utf8) shouldBe Some("from t1")
    t3.rollback()
    store.close()
  }

  test("should refuse overlapping prefixes") {
    intercept[IllegalArgumentException] {
      IndexedTable(Bytes("t/"), Seq(SecondaryIndex(Bytes("t/x"), identity)))
    }
  }

end IndexedTableTest
