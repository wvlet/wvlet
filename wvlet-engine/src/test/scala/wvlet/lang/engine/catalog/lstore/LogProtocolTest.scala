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
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/**
  * The protocol in `protocol/<n>.json`: which builds open and commit to a database, how features
  * are added, and that a writer that checked an older protocol can't slip a commit past a newer one
  */
class LogProtocolTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val cols      = Seq(ColumnDef("id", "long"))
  private val readerF   = LogFeature("test_reader", reader = true)
  private val writerF   = LogFeature("test_writer", reader = false)
  private val knowsBoth = LogProtocol.Support(known = Set(readerF, writerF))

  private def text(s: LogStorage, path: String): String = String(
    s.read(path).get,
    StandardCharsets.UTF_8
  )

  private def unsupported(body: => Any): String =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
    e.getMessage

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  test("should write a protocol with no features as revision 1") {
    val s = newStorage()
    val c = LogCatalog.create(s)
    text(s, LogProtocol.path(1)) shouldBe
      s"""{"id":"${c.id}","format":1,"reader_features":{},"writer_features":{}}"""
    c.protocol shouldBe LogProtocol(c.id)
    committed(c.commit(Seq(CreateTable("t", cols))))
    s.list(LogProtocol.folder) shouldBe Seq(LogProtocol.path(1))
    c.batches(1, 1).head._2.transactions.head.reads shouldBe Map.empty
  }

  test("should add a reader feature with the first list, struct, or map column") {
    val nested   = Set(LogProtocol.NestedColumns)
    val older    = LogProtocol.Support(known = LogProtocol.current.known -- nested)
    val s        = newStorage()
    val c        = LogCatalog.create(s)
    def names    = LogProtocol.read(s).readerFeatures.keySet
    def olderCan = LogCatalog.open(s, support = older)
    def table    = c.latest.tableId("t").get
    committed(c.commit(Seq(CreateTable("t", cols :+ ColumnDef("x", "any")))))
    names shouldBe Set.empty
    olderCan
    val added = SchemaColumn(None, "l", "struct(\"a\" long)[]")
    committed(c.commit(Seq(SetSchema(table, 1, Seq(SchemaColumn(Some(0), "id", "long"), added)))))
    names shouldBe Set("nested_columns")
    unsupported(olderCan) shouldContain "nested_columns"

    val created = newStorage()
    val c2      = LogCatalog.create(created)
    committed(c2.commit(Seq(CreateTable("t", Seq(ColumnDef("m", "map(string, long)"))))))
    unsupported(LogCatalog.open(created, support = older)) shouldContain "nested_columns"
  }

  test("should refuse to open a database of another format or with an unknown reader feature") {
    val s = newStorage()
    LogCatalog.create(s, support = knowsBoth).enableFeatures(Set(readerF))
    unsupported(LogCatalog.open(s)) shouldContain "reader features this build doesn't know"
    LogCatalog.open(s, support = knowsBoth).protocol.revision shouldBe 2

    val v2 = newStorage()
    v2.put(LogProtocol.path(1), LogProtocol("x", format = 2).encode)
    unsupported(LogCatalog.open(v2)) shouldContain "format 2 isn't supported"
    val bad = newStorage()
    bad.put(LogProtocol.path(1), """{"id":"x","format":1}""".getBytes(StandardCharsets.UTF_8))
    unsupported(LogCatalog.open(bad)) shouldContain s"Invalid ${LogProtocol.path(1)}"
    intercept[WvletLangException](LogCatalog.open(newStorage())).statusCode shouldBe
      StatusCode.CATALOG_NOT_FOUND
  }

  test("should name the wvlet version to upgrade to when a build lacks a feature") {
    val s = MemoryLogStorage()
    LogCatalog.create(s, support = knowsBoth.copy(build = "2026.12.1")).enableFeatures(Set(readerF))
    text(s, LogProtocol.path(2)) shouldContain """"reader_features":{"test_reader":"2026.12.1"}"""
    unsupported(LogCatalog.open(s)) shouldContain
      "test_reader; upgrade to wvlet 2026.12.1 or later, which added it"
    // A later build adding another feature keeps the first one's version
    LogCatalog
      .open(s, support = knowsBoth.copy(build = "2026.12.10"))
      .enableFeatures(Set(readerF, writerF))
    val p = LogProtocol.read(s)
    (p.readerFeatures, p.writerFeatures) shouldBe
      (Map("test_reader" -> "2026.12.1"), Map("test_writer" -> "2026.12.10"))
    unsupported(LogCatalog.open(s)) shouldContain "upgrade to wvlet 2026.12.1 or later"
    val readerOnly = LogProtocol.Support(known = Set(readerF))
    unsupported(
      LogCatalog.open(s, support = readerOnly).commit(Seq(CreateTable("t", cols)))
    ) shouldContain "test_writer; upgrade to wvlet 2026.12.10 or later"
  }

  test("should order wvlet versions by their numbers") {
    Seq("2026.12.10", "2026.9.0", "2026.12.1-3-g1234-SNAPSHOT", "2026.12.2").sorted(using
      LogProtocol.versionOrder
    ) shouldBe Seq("2026.9.0", "2026.12.1-3-g1234-SNAPSHOT", "2026.12.2", "2026.12.10")
  }

  test("should open but not commit to a database with an unknown writer feature") {
    val s = newStorage()
    val c = LogCatalog.create(s, support = knowsBoth)
    committed(c.commit(Seq(CreateTable("t", cols))))
    c.enableFeatures(Set(writerF))
    val old = LogCatalog.open(s)
    old.latest.tables.map(_._2.name).toSeq shouldBe Seq("t")
    unsupported(old.commit(Seq(CreateTable("u", cols)))) shouldContain
      "writer features this build doesn't know: test_writer"
    committed(c.commit(Seq(CreateTable("u", cols))))
  }

  test("should add a feature at the first commit that needs it, and record the revision") {
    val s       = newStorage()
    val support = knowsBoth.copy(requiredBy =
      tx => Set(writerF).filter(_ => tx.operations.exists(_.tag == 2))
    )
    val c = LogCatalog.create(s, support = support)
    committed(c.commit(Seq(CreateTable("t", cols))))
    c.protocol.revision shouldBe 1
    val t = c.latest.tables.next()._1
    committed(c.commit(Seq(DropTable(t))))
    c.protocol.writerFeatures.keys.toSeq shouldBe Seq("test_writer")
    c.protocol.revision shouldBe 2
    s.list(LogProtocol.folder) shouldBe Seq(LogProtocol.path(1), LogProtocol.path(2))
    c.batches(1, 2).map(_._2.transactions.head.reads) shouldBe Seq(Map.empty, Map("protocol" -> 2L))
  }

  test("should reject a commit checked under an older protocol than the log has reached") {
    val s     = newStorage()
    val newer = LogCatalog.create(s, support = knowsBoth)
    committed(newer.commit(Seq(CreateTable("t", cols))))
    // Opened before the writer feature was added, so its own check passes
    val older = LogCatalog.open(s)
    newer.enableFeatures(Set(writerF))
    committed(newer.commit(Seq(CreateTable("u", cols))))
    older.commit(Seq(CreateTable("v", cols))) match
      case CommitResult.Conflict(reason) =>
        reason shouldContain "writer features this build doesn't know"
      case other =>
        fail(s"Expected a conflict: ${other}")
    older.latest.tables.map(_._2.name).toSeq.sorted shouldBe Seq("t", "u")
  }

  test("should use the features of a revision its writer put before it stopped") {
    val s = newStorage()
    val c = LogCatalog.create(s, support = knowsBoth)
    s.putIfAbsent(LogProtocol.path(2), c.protocol.withFeatures(Set(writerF)).encode)
    val older = LogCatalog.open(s)
    older.protocol.revision shouldBe 2
    committed(LogCatalog.open(s, support = knowsBoth).commit(Seq(CreateTable("t", cols))))
    unsupported(older.commit(Seq(CreateTable("u", cols))))
  }

  test("should add a feature on top of a revision another writer put") {
    val s = newStorage()
    val a = LogCatalog.create(s, support = knowsBoth)
    val b = LogCatalog.open(s, support = knowsBoth)
    a.enableFeatures(Set(readerF))
    b.enableFeatures(Set(writerF))
    val p = LogCatalog.open(s, support = knowsBoth).protocol
    (p.features, p.revision) shouldBe (Set(readerF, writerF), 3L)
    intercept[WvletLangException](a.enableFeatures(Set(LogFeature("other", reader = false))))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

end LogProtocolTest
