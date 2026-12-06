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
  * The protocol in `catalog.json`: which builds open and commit to a database, how features are
  * added, and that a writer that checked an older protocol can't slip a commit past a newer one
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

  test("should write a protocol with no features that builds before the protocol still open") {
    val s = newStorage()
    val c = LogCatalog.create(s)
    text(s, "catalog.json") shouldBe
      s"""{"id":"${c
          .id}","format":1,"minReaderVersion":1,"minWriterVersion":1,"readerFeatures":[],""" +
      """"writerFeatures":[],"revision":0}"""
    c.protocol shouldBe LogProtocol(c.id)
    committed(c.commit(Seq(CreateTable("t", cols))))
    s.list("catalog/") shouldBe Nil
  }

  test("should open a catalog.json written before the protocol") {
    val s = newStorage()
    s.put("catalog.json", """{"id":"legacy","format":1}""".getBytes(StandardCharsets.UTF_8))
    val c = LogCatalog.open(s)
    c.protocol shouldBe LogProtocol("legacy")
    committed(c.commit(Seq(CreateTable("t", cols))))
    text(s, "catalog.json") shouldBe """{"id":"legacy","format":1}"""
    unsupported {
      s.put("catalog.json", """{"id":"x","format":2}""".getBytes(StandardCharsets.UTF_8))
      LogCatalog.open(s)
    } shouldContain "Catalog format 2"
  }

  test(
    "should refuse to open a database with an unknown reader feature or a newer reader version"
  ) {
    val s = newStorage()
    LogCatalog.create(s, support = knowsBoth).enableFeatures(Set(readerF))
    text(s, "catalog.json") shouldContain """"format":2"""
    text(s, "catalog.json") shouldContain """"readerFeatures":["test_reader"]"""
    unsupported(LogCatalog.open(s)) shouldContain "reader features this build doesn't know"
    LogCatalog.open(s, support = knowsBoth).protocol.revision shouldBe 1

    val v2 = newStorage()
    v2.put("catalog.json", LogProtocol("x", minReaderVersion = 2).encode)
    unsupported(LogCatalog.open(v2)) shouldContain "reader version 2"
  }

  test("should name the wvlet version to upgrade to when a build lacks a feature") {
    val s = MemoryLogStorage()
    LogCatalog.create(s, support = knowsBoth.copy(build = "2026.12.1")).enableFeatures(Set(readerF))
    text(s, "catalog.json") shouldContain """"featureBuilds":{"test_reader":"2026.12.1"}"""
    unsupported(LogCatalog.open(s)) shouldContain
      "test_reader; upgrade to wvlet 2026.12.1 or later, which added it"
    // A later build adding another feature keeps the first one's version
    LogCatalog.open(s, support = knowsBoth.copy(build = "2026.12.10")).enableFeatures(Set(writerF))
    LogProtocol.read(s).featureBuilds shouldBe
      Map("test_reader" -> "2026.12.1", "test_writer" -> "2026.12.10")
    unsupported(LogCatalog.open(s)) shouldContain "upgrade to wvlet 2026.12.1 or later"
    val writerOnly = LogProtocol.Support(known = Set(readerF))
    unsupported(
      LogCatalog.open(s, support = writerOnly).commit(Seq(CreateTable("t", cols)))
    ) shouldContain "test_writer; upgrade to wvlet 2026.12.10 or later"
    // A database whose protocol records no version still names the features
    s.put("catalog.json", LogProtocol("x", readerFeatures = Seq("test_reader")).encode)
    s.list("catalog/").foreach(s.delete)
    unsupported(LogCatalog.open(s)) shouldContain
      "test_reader; upgrade wvlet to a release that supports them"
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
    c.protocol.revision shouldBe 0
    val t = c.latest.tables.next()._1
    committed(c.commit(Seq(DropTable(t))))
    c.protocol.writerFeatures shouldBe Seq("test_writer")
    c.protocol.revision shouldBe 1
    s.list("catalog/") shouldBe Seq(LogProtocol.claimPath(1))
    val batches = (1L to 2L).map(i =>
      wvlet.lang.lstore.LogBatchCodec.decode(s.read(wvlet.lang.lstore.LogStorage.logPath(i)).get)
    )
    batches.map(_.transactions.head.reads) shouldBe Seq(Map.empty, Map("catalog.json" -> 1L))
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

  test("should take a claim whose replace of catalog.json didn't finish, without writing on read") {
    val s      = newStorage()
    val c      = LogCatalog.create(s, support = knowsBoth)
    val before = text(s, "catalog.json")
    // A writer that crashed after its claim and before replacing catalog.json
    s.putIfAbsent(LogProtocol.claimPath(1), c.protocol.withFeatures(Set(writerF)).encode)
    val older = LogCatalog.open(s)
    older.protocol.revision shouldBe 1
    val reopened = LogCatalog.open(s, support = knowsBoth)
    reopened.protocol.revision shouldBe 1
    text(s, "catalog.json") shouldBe before
    // A commit finishes the replace first, so builds before the protocol see format 2
    committed(reopened.commit(Seq(CreateTable("t", cols))))
    text(s, "catalog.json") shouldContain """"format":2"""
    unsupported(older.commit(Seq(CreateTable("u", cols))))
  }

  test("should add a feature on top of a claim another writer won") {
    val s = newStorage()
    val a = LogCatalog.create(s, support = knowsBoth)
    val b = LogCatalog.open(s, support = knowsBoth)
    a.enableFeatures(Set(readerF))
    b.enableFeatures(Set(writerF))
    val p = LogCatalog.open(s, support = knowsBoth).protocol
    (p.readerFeatures, p.writerFeatures, p.revision) shouldBe
      (Seq("test_reader"), Seq("test_writer"), 2L)
    intercept[WvletLangException](a.enableFeatures(Set(LogFeature("other", reader = false))))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

end LogProtocolTest
