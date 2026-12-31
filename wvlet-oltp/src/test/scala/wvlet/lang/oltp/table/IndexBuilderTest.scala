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
package wvlet.lang.oltp.table

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.CommitCheck
import wvlet.lang.oltp.CommitRequest
import wvlet.lang.oltp.OltpStore
import wvlet.uni.test.UniTest

class IndexBuilderTest extends UniTest:
  private val plain = OltpTable(
    "t",
    Seq(OltpColumn("id", ColumnType.Int8), OltpColumn("v", ColumnType.Text)),
    Seq("id")
  )

  private val indexed = plain.withIndexes(Seq("v"))

  /** A store that rejects every commit once `commitsLeft` have passed */
  private class LimitedStore extends AutoCloseable:
    @volatile
    var commitsLeft: Int = Int.MaxValue

    val store: OltpStore = OltpStore.inMemory(check =
      Some(
        new CommitCheck:
          override def check(req: CommitRequest, version: Long): Option[String] =
            commitsLeft -= 1
            Option.when(commitsLeft < 0)("no commits left")
      )
    )

    /** Aligns the indexes with `t`; whether the commits sufficed */
    def align(t: OltpTable, commits: Int = Int.MaxValue): Boolean =
      commitsLeft = commits
      try
        IndexBuilder(store, batchRows = 2).align(t)
        true
      catch
        case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
          false
      finally
        commitsLeft = Int.MaxValue

    def put(t: OltpTable, rows: (Long, String)*): Unit =
      val tx = store.begin()
      rows.foreach { (id, v) =>
        val row = Array[Any](id, v)
        t.table.upsert(tx, t.keyOfRow(row), t.encodeRow(row))
      }
      tx.commit()

    /** The entries of the index on `v`, in index order */
    def entries: Seq[(Any, Any)] =
      val tx = store.begin()
      try indexed
          .indexOf(1)
          .entries(tx)
          .map { (v, pk) =>
            val value =
              if v(0) == 0 then
                null
              else
                v.slice(1, v.length).utf8
            value -> TableCodec.decodeKey(ColumnType.Int8, pk)
          }
      finally tx.rollback()

    override def close(): Unit = store.close()

  end LimitedStore

  private def withStore(body: LimitedStore => Unit): Unit =
    val s = LimitedStore()
    try body(s)
    finally s.close()

  private val rows = Seq(1L -> "b", 2L -> "a", 3L -> null, 4L -> "b", 5L -> "c", 6L -> "a")

  private val entriesOfRows = Seq[(Any, Any)](
    (null, 3L),
    "a" -> 2L,
    "a" -> 6L,
    "b" -> 1L,
    "b" -> 4L,
    "c" -> 5L
  )

  /** Runs `body` with 0, 1, 2, ... commits until it returns true: a crash after each commit */
  private def withEachCrash(body: Int => Boolean): Unit =
    var commits = 0
    while !body(commits) do
      commits += 1
    commits > 1 shouldBe true

  test("should build a new index again after a crash at any commit of its build") {
    withEachCrash { commits =>
      var ended = false
      withStore { s =>
        s.put(plain, rows*)
        ended = s.align(indexed, commits)
        s.align(indexed) shouldBe true
        s.entries shouldBe entriesOfRows
      }
      ended
    }
  }

  test("should build a returning index again after a crash at any commit of its removal") {
    withEachCrash { commits =>
      var ended = false
      withStore { s =>
        s.put(indexed, rows*)
        ended = s.align(plain, commits)
        if ended then
          s.entries shouldBe Nil
        s.align(indexed) shouldBe true
        s.entries shouldBe entriesOfRows
      }
      ended
    }
  }

  test("should replace an index whose last row was written without it") {
    withStore { s =>
      s.put(indexed, 1L -> "a", 2L -> "b")
      // As a build that didn't align indexes left it: row 2 has a stale entry, and row 3 none
      s.put(plain, 2L -> "c", 3L -> "d")
      s.align(indexed) shouldBe true
      s.entries shouldBe Seq("a" -> 1L, "c" -> 2L, "d" -> 3L)
    }
  }

  test("should delete the entries of an index on an empty table") {
    withStore { s =>
      s.put(indexed, 1L -> "a")
      val tx = s.store.begin()
      plain.table.delete(tx, plain.encodeKey(Seq(1L)))
      tx.commit()
      s.align(indexed) shouldBe true
      s.entries shouldBe Nil
    }
  }

  test("should write nothing when the indexes match the table") {
    withStore { s =>
      s.put(indexed, rows*)
      s.align(indexed, commits = 0) shouldBe true
    }
  }

  test("should find the last key under a prefix") {
    def bytes(b: Int*): Bytes = Bytes(b.map(_.toByte).toArray)
    val keys                  = Seq(
      bytes(5),
      bytes(5, 0),
      bytes(5, 0, 0),
      bytes(5, 0, 0xff),
      bytes(5, 7),
      bytes(5, 7, 1),
      bytes(5, 7, 0x80, 3),
      bytes(5, 7, 0x80, 0xfe),
      bytes(5, 0xff),
      bytes(5, 0xff, 0xff),
      bytes(5, 0xff, 0xff, 0)
    )
    withStore { s =>
      val builder = IndexBuilder(s.store)
      builder.lastIn(bytes(5)) shouldBe None
      val others = s.store.begin()
      others.put(bytes(4, 9), Bytes.empty)
      others.put(bytes(6), Bytes.empty)
      others.commit()
      keys.foreach { k =>
        val tx = s.store.begin()
        tx.put(k, Bytes("v"))
        tx.commit()
        builder.lastIn(bytes(5)) shouldBe Some(k -> Bytes("v"))
      }
    }
  }

end IndexBuilderTest
