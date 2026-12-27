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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

/** Runs `before` once, just before the first put of a log record, as a competing process would */
class RacingStorage(underlying: LogStorage) extends LogStorage:
  @volatile
  var before: Option[() => Unit] = None

  override def read(path: String): Option[Array[Byte]] = underlying.read(path)
  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = underlying
    .list(prefix, after, limit)

  override def put(path: String, bytes: Array[Byte]): Unit = underlying.put(path, bytes)
  override def delete(path: String): Unit                  = underlying.delete(path)

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    if path.startsWith("log/") then
      val hook = before
      before = None
      hook.foreach(_())
    underlying.putIfAbsent(path, bytes)

class StagedChangesTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val cols = Seq(ColumnDef("x", "int"))

  private def file(path: String, lo: Long = 0, hi: Long = 100): DataFile = DataFile(
    path,
    10,
    100,
    Seq(ColumnStats(0, LongValue(lo), LongValue(hi), 0))
  )

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def conflict(r: CommitResult): String =
    r match
      case CommitResult.Conflict(reason) =>
        reason
      case other =>
        fail(s"Expected a conflict: ${other}")

  private def paths(r: CatalogReader, name: String): Seq[String] = r
    .tableId(name)
    .map(id => r.files(id).map(_._2.file.path).sorted)
    .getOrElse(Seq.empty)

  /** A catalog with table t holding one file */
  private def withTable(storage: LogStorage = newStorage()): (LogCatalog, LogId) =
    val c = LogCatalog.create(storage)
    committed(
      c.stage() { tx =>
        val i = tx.stage(Seq(CreateTable("t", cols)))
        tx.append(AddFiles(LogId.created(i), 1, Seq(file("data/t0.parquet"))))
      }
    )
    (c, c.latest.tableId("t").get)

  test("should publish several tables at one version, or none") {
    val (c, _) = withTable()
    val before = c.head
    val seq    = committed(
      c.stage() { tx =>
        Seq("fact", "summary").foreach { name =>
          val i = tx.stage(Seq(CreateTable(name, cols)))
          tx.append(AddFiles(LogId.created(i), 1, Seq(file(s"data/${name}.parquet"))))
        }
      }
    )
    seq shouldBe before + 1
    c.at(before).tableId("fact") shouldBe None
    c.at(before).tableId("summary") shouldBe None
    paths(c.at(seq), "fact") shouldBe Seq("data/fact.parquet")
    paths(c.at(seq), "summary") shouldBe Seq("data/summary.parquet")
    c.at(seq).commits.size shouldBe 2
  }

  test("should let a statement read the earlier statements' writes, and audit what commits") {
    val (c, t) = withTable()
    val tx     = c.begin()
    tx.replace(t, AddFiles(t, 1, Seq(file("data/t1.parquet"))))
    val i = tx.stage(Seq(CreateTable("daily", cols)))
    // The overlay shows staged writes; the catalog doesn't
    paths(tx.overlay, "t") shouldBe Seq("data/t1.parquet")
    tx.tableRef("daily") shouldBe Some(LogId.created(i))
    // A provisional id read from the overlay is staged as a reference too
    tx.append(AddFiles(tx.overlay.tableId("daily").get, 1, Seq(file("data/d.parquet"))))
    tx.operations.last shouldBe AddFiles(LogId.created(i), 1, Seq(file("data/d.parquet")))
    paths(c.latest, "t") shouldBe Seq("data/t0.parquet")
    c.latest.tableId("daily") shouldBe None
    val audited = Seq("t", "daily").map(paths(tx.overlay, _))
    val seq     = committed(tx.commit())
    Seq("t", "daily").map(paths(c.at(seq), _)) shouldBe audited
    StagedChanges.pending(c) shouldBe Seq.empty
  }

  test("should fail a staged save to after a concurrent append, but not a staged append") {
    val (c, t) = withTable()
    val saveTo = c.begin()
    saveTo.replace(t, AddFiles(t, 1, Seq(file("data/new.parquet"))))
    val append = c.begin()
    append.append(AddFiles(t, 1, Seq(file("data/a.parquet"))))
    // Another process appends after both bases
    committed(
      LogCatalog.open(c.storage).stage()(_.append(AddFiles(t, 1, Seq(file("data/b.parquet")))))
    )
    committed(append.commit())
    conflict(saveTo.commit()) shouldContain "changed at seq"
    paths(c.latest, "t") shouldBe Seq("data/a.parquet", "data/b.parquet", "data/t0.parquet")
    StagedChanges.pending(c) shouldBe Seq.empty
  }

  test("should retry a lost race without the client noticing") {
    val storage = RacingStorage(newStorage())
    val (c, t)  = withTable(storage)
    val other   = LogCatalog.open(storage)
    val tx      = c.begin()
    tx.append(AddFiles(t, 1, Seq(file("data/mine.parquet"))))
    // Another process takes the seq this commit tries
    storage.before = Some(() =>
      committed(other.stage()(_.append(AddFiles(t, 1, Seq(file("data/theirs.parquet"))))))
    )
    val base = c.head
    committed(tx.commit()) shouldBe base + 2
    c.lostRaces shouldBe 1
    paths(c.latest, "t") shouldBe Seq("data/mine.parquet", "data/t0.parquet", "data/theirs.parquet")
  }

  test("should report a real conflict found after a lost race") {
    val storage = RacingStorage(newStorage())
    val (c, t)  = withTable(storage)
    val other   = LogCatalog.open(storage)
    val tx      = c.begin()
    tx.replace(t, AddFiles(t, 1, Seq(file("data/mine.parquet"))))
    storage.before = Some(() =>
      committed(other.stage()(_.append(AddFiles(t, 1, Seq(file("data/theirs.parquet"))))))
    )
    conflict(tx.commit()) shouldContain "changed at seq"
    c.lostRaces shouldBe 1
  }

  test("should fail a staged delete only when a file added since its base can match") {
    val (c, t)                  = withTable()
    val pred                    = Seq(ColumnRange(0, LongValue(10), LongValue(20)))
    def delete(): StagedChanges =
      val tx  = c.begin()
      val old = tx.overlay.files(t).filter(_._2.file.path == "data/t0.parquet").map(_._1)
      tx.rewrite(t, old, AddFiles(t, 1, Seq(file("data/t0b.parquet", 50, 100))), pred)
      tx
    val outside = delete()
    committed(c.stage()(_.append(AddFiles(t, 1, Seq(file("data/far.parquet", 30, 40))))))
    committed(outside.commit())

    // A concurrent append that can match aborts it
    committed(
      c.stage() { tx =>
        val old = tx.overlay.files(t).filter(_._2.file.path == "data/t0b.parquet").map(_._1)
        tx.rewrite(t, old, AddFiles(t, 1, Seq(file("data/t0.parquet"))), pred)
      }
    )
    val inside = delete()
    committed(c.stage()(_.append(AddFiles(t, 1, Seq(file("data/near.parquet", 15, 15))))))
    conflict(inside.commit()) shouldContain "may match"
  }

  test("should leave no visible change when discarded, or when the body throws") {
    val (c, t) = withTable()
    val head   = c.head
    val tx     = c.begin()
    tx.replace(t, AddFiles(t, 1, Seq(file("data/x.parquet"))))
    StagedChanges.pending(c) shouldBe Seq(tx.txId)
    tx.discard()
    StagedChanges.pending(c) shouldBe Seq.empty
    intercept[WvletLangException](tx.commit()).statusCode shouldBe StatusCode.UNEXPECTED_STATE
    tx.discard()
    intercept[IllegalStateException] {
      c.stage() { s =>
        s.append(AddFiles(t, 1, Seq(file("data/y.parquet"))))
        throw IllegalStateException("build failed")
      }
    }
    c.head shouldBe head
    StagedChanges.pending(c) shouldBe Seq.empty
    paths(c.latest, "t") shouldBe Seq("data/t0.parquet")
  }

  test("should refuse an invalid operation when staging it, and keep what was staged") {
    val (c, t) = withTable()
    val tx     = c.begin()
    tx.append(AddFiles(t, 1, Seq(file("data/a.parquet"))))
    intercept[WvletLangException](tx.stage(Seq(CreateTable("t", cols)))).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    tx.operations.size shouldBe 1
    committed(tx.commit())
  }

  test("should resume a staged changeset in another process and commit it once") {
    val storage = newStorage()
    val (c, t)  = withTable(storage)
    val tx      = c.begin(author = "agent")
    val i       = tx.stage(Seq(CreateTable("u", cols)))
    tx.append(AddFiles(LogId.created(i), 1, Seq(file("data/u.parquet"))))
    tx.replace(t, AddFiles(t, 1, Seq(file("data/t1.parquet"))))

    // Another process resumes it; the original "crashed"
    val p2      = LogCatalog.open(storage)
    val resumed = StagedChanges.resume(p2, tx.txId)
    resumed.base shouldBe tx.base
    resumed.author shouldBe "agent"
    paths(resumed.overlay, "u") shouldBe Seq("data/u.parquet")
    // It lands, but the process dies before removing staging/<txId>
    val seq = committed(p2.commitAll(Seq(resumed.toTransaction)).head)
    StagedChanges.pending(p2) shouldBe Seq(tx.txId)

    // A third process finishes it: the commit happens once
    val p3 = LogCatalog.open(storage)
    committed(StagedChanges.resume(p3, tx.txId).commit()) shouldBe seq
    p3.head shouldBe seq
    StagedChanges.pending(p3) shouldBe Seq.empty
    paths(p3.latest, "u") shouldBe Seq("data/u.parquet")
    p3.latest.commits.count(_._1 == tx.txId) shouldBe 1
  }

end StagedChangesTest
