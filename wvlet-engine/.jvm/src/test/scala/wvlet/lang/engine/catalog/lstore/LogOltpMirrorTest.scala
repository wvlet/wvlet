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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** The commit rule of tables mirrored from an OLTP source */
class LogOltpMirrorTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))

  private def rows(kvs: (Long, Long)*): Seq[Batch] = Seq(
    Batch(
      Array(Vec.fromValues(PType.Int64, kvs.map(_._1)), Vec.fromValues(PType.Int64, kvs.map(_._2))),
      kvs.size
    )
  )

  private def warehouse(): LogWarehouse =
    val root =
      s"target/engine-lstore-oltp-mirror/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    new LogWarehouse(root, LogWarehouse.openOrCreate(root))

  private def mirror(source: String, version: Long): Map[String, String] = Map(
    OltpMirror.sourceProperty  -> source,
    OltpMirror.versionProperty -> version.toString
  )

  // One batch of source `src`: replaces the table's rows and records the version
  private def batch(w: LogWarehouse, version: Long, kvs: (Long, Long)*): Unit =
    w.beginTransaction()
    try
      w.replace("m", schema, rows(kvs*), mirror("src", version))
      w.recordReads(Map(OltpMirror.readsKey("src") -> version))
    catch
      case e: Throwable =>
        w.endTransaction(publish = false)
        throw e
    w.endTransaction(publish = true)
    w.refresh()

  private def kvs(t: TableSource): Seq[(Long, Long)] =
    t.scan(ScanSpec())
      .flatMap(b =>
        (0 until b.size).map(i =>
          (b.column(0).get(i).asInstanceOf[Long], b.column(1).get(i).asInstanceOf[Long])
        )
      )
      .toSeq
      .sorted

  private def conflict(body: => Any): String =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    e.getMessage

  test("should set the source and its version on the table") {
    val w = warehouse()
    batch(w, 1, 1L -> 10L)
    w.catalog.latest.tableNamed("m").get._2.properties shouldBe mirror("src", 1)
  }

  test("should reject a batch at or below the mirror's version") {
    val w = warehouse()
    batch(w, 3, 1L -> 10L)
    conflict(batch(w, 3, 1L -> 99L)) shouldContain "is at version 3 of OLTP source src"
    conflict(batch(w, 2, 1L -> 99L)) shouldContain "not below 2"
    kvs(w.table("m")) shouldBe Seq(1L -> 10L)
    batch(w, 4, 1L -> 11L)
    kvs(w.table("m")) shouldBe Seq(1L -> 11L)
  }

  test("should reject writes to a mirror by anyone but its subscriber") {
    val w              = warehouse()
    batch(w, 1, 1L -> 10L)
    val key            = rows(1L -> 10L).map(_.select(Array(0)))
    val (parts, close) = w.parts("m", schema)
    val files          = parts.map(_.filePath)
    close()
    val writes = Seq[(String, () => Any)](
      "append"     -> (() => w.append("m", schema, rows(2L -> 20L))),
      "properties" -> (() => w.setProperties("m", Map("owner" -> "me"))),
      "rename"     -> (() => w.rename("m", "m2")),
      "restore"    -> (() => w.restoreTable("m", Some(1L), None)),
      "upsert"     -> (() => w.upsertByKey("m", schema, Seq("k"), key, Nil)),
      "delete"     -> (() => w.replaceFiles("m", schema, files, Nil)),
      "truncate"   -> (() => w.removeRows("m", schema)),
      "columns"    -> (
        () =>
          w.alter(
            "m",
            Seq(TableAlteration.AddColumn(Field("x", PType.Int64))),
            () => Nil,
            rewriteFiles = false
          )
      )
    )
    writes.foreach((name, write) =>
      s"${name}: ${conflict(write())}" shouldContain "only its subscriber writes it"
    )
    // A commit that records another source can't write it either
    w.beginTransaction()
    w.append("m", schema, rows(2L -> 20L))
    w.recordReads(Map(OltpMirror.readsKey("other") -> 9L))
    conflict(w.endTransaction(publish = true))
    w.refresh()
    kvs(w.table("m")) shouldBe Seq(1L -> 10L)
  }

  test("should reject a batch that doesn't set the mirror's version") {
    val w = warehouse()
    batch(w, 1, 1L -> 10L)
    w.beginTransaction()
    w.append("m", schema, rows(2L -> 20L))
    w.recordReads(Map(OltpMirror.readsKey("src") -> 2L))
    conflict(w.endTransaction(publish = true)) shouldContain "doesn't set table m to version 2"
  }

  test("should reject a marked batch unless the mirror is as the batch read it") {
    val w  = warehouse()
    def id = w.catalog.latest.tableNamed("m").get._1
    def marked(version: Long, mark: Long, base: => Map[String, Long]) =
      w.beginTransaction()
      val reads = base
      w.replace(
        "m",
        schema,
        rows(version -> mark),
        mirror("src", version) ++ Option.when(mark != 0)(OltpMirror.markProperty -> mark.toString)
      )
      w.recordReads(Map(OltpMirror.readsKey("src") -> version) ++ reads)
      w.endTransaction(publish = true)
      w.refresh()
    batch(w, 1, 1L -> 10L)
    // The first mark needs the version read, which had none
    conflict(marked(2, 7, Map.empty)) shouldContain "doesn't record the version and mark"
    marked(2, 7, OltpMirror.baseReads(id, 1, 0))
    conflict(marked(3, 7, Map.empty)) shouldContain "doesn't record the version and mark"
    conflict(marked(3, 7, OltpMirror.baseReads(id, 1, 0))) shouldContain "no longer at version 1"
    conflict(marked(3, 7, OltpMirror.baseReads(id, 2, 8))) shouldContain "no longer at version 2"
    // As a batch of an older build would
    conflict(marked(3, 0, OltpMirror.baseReads(id, 2, 7))) shouldContain "doesn't set the history"
    conflict(batch(w, 3, 1L -> 10L))
    w.rewriteFiles("m")
    marked(3, 9, OltpMirror.baseReads(id, 2, 7))
    kvs(w.table("m")) shouldBe Seq(3L -> 9L)
    LogProtocol.read(w.catalog.storage).writerFeatures.keySet shouldBe
      Set(LogProtocol.OltpMirrorMarks.name)
  }

  test("should reject a restore of a dropped mirror by anyone but its subscriber") {
    val w = warehouse()
    batch(w, 1, 1L -> 10L)
    batch(w, 2, 1L -> 11L)
    w.drop("m")
    w.refresh()
    conflict(w.restoreTable("m", Some(2L), None)) shouldContain "only its subscriber writes it"
  }

  test("should let anyone compact or drop a mirror") {
    val w = warehouse()
    batch(w, 1, 1L -> 10L)
    w.beginTransaction()
    w.replace("m", schema, rows(1L -> 10L, 2L -> 20L), mirror("src", 2))
    w.recordReads(Map(OltpMirror.readsKey("src") -> 2L))
    w.endTransaction(publish = true)
    w.refresh()
    w.beginTransaction()
    w.replace("m", schema, rows(1L -> 11L, 2L -> 20L), mirror("src", 3))
    w.append("m", schema, rows(3L -> 30L))
    w.recordReads(Map(OltpMirror.readsKey("src") -> 3L))
    w.endTransaction(publish = true)
    w.refresh()
    w.rewriteFiles("m").filesMerged shouldBe 2
    w.refresh()
    kvs(w.table("m")) shouldBe Seq(1L -> 11L, 2L -> 20L, 3L -> 30L)
    w.drop("m")
    w.refresh()
    w.catalog.latest.tableNamed("m") shouldBe None
  }

  test("should keep a mirror's reads and properties in staged changes that are resumed") {
    val w      = warehouse()
    val staged = w.catalog.begin()
    staged.recordReads(Map(OltpMirror.readsKey("src") -> 5L))
    val resumed = StagedChanges.resume(w.catalog, staged.txId)
    resumed.reads shouldBe Map(OltpMirror.readsKey("src") -> 5L)
    resumed.discard()
  }

end LogOltpMirrorTest
