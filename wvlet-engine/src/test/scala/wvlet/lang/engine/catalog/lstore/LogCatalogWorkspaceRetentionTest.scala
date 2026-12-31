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
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/** A workspace's own retention properties, and `dropped_days` for dropped workspaces */
class LogCatalogWorkspaceRetentionTest extends UniTest:
  private val day        = 24L * 3600 * 1000
  private def afterGrace = System.currentTimeMillis() + 4 * day

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def commit(c: LogCatalog, txId: String, ops: Seq[CatalogOp]): Long = committed(
    c.commitAll(Seq(c.transaction(ops, Nil, txId = txId))).head
  )

  private def upload(storage: LogStorage, txId: String, text: String): WorkspaceEntry =
    val bytes = text.getBytes(StandardCharsets.UTF_8)
    val path  = s"workspaces/w/${txId}-0"
    storage.put(path, bytes)
    WorkspaceEntry(path, bytes.length, PartitionSets.checksum(bytes), Encoding.sha256(bytes))

  // A workspace with `properties` and two versions of a.md; returns the version of the first
  private def withDocs(properties: Map[String, String]): (LogStorage, LogCatalog, LogId, Long) =
    val storage = MemoryLogStorage()
    val c       = LogCatalog.create(storage)
    commit(c, "t0", Seq(CreateWorkspace("docs", properties)))
    val w  = c.latest.tableId("docs").get
    val s1 = commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t1", "one")))))
    commit(c, "t2", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t2", "two")))))
    (storage, c, w, s1)

  private def objects(storage: LogStorage): Seq[String] = storage.list("workspaces/")

  test("should keep a workspace's versions for its own retention.days") {
    val (storage, c, w, s1) = withDocs(Map(RetentionPolicy.DaysProperty -> "30"))
    val first               = afterGrace
    c.expire(Some(RetentionPolicy(0, 1)), now = first)
    c.expire(Some(RetentionPolicy(0, 1)), now = first + 4 * day)
    (c.floor.of(w) <= s1) shouldBe true
    CatalogExpiry.checkRetained(c, Some(w), s1, "docs")
    objects(storage) shouldBe Seq("workspaces/w/t1-0", "workspaces/w/t2-0")
  }

  test("should write a workspace's chunks again without the versions a moved horizon prunes") {
    val (storage, c, w, _) = withDocs(Map.empty)
    val before             = c.compact().get.state.workspaces(w)
    c.relations.workspaceFiles.versions((w, "a.md")).size shouldBe 2
    c.expire(Some(RetentionPolicy(0, 1)), now = afterGrace)
    c.expire(Some(RetentionPolicy(0, 1)), now = afterGrace + 4 * day)
    val after = c.compact().get.state.workspaces(w)
    after.map(_.segment).intersect(before.map(_.segment)) shouldBe Nil
    // The root alone holds only the version a read at or above the horizon sees
    val opened = LogCatalog.open(storage)
    opened.root.map(_.seq) shouldBe c.root.map(_.seq)
    opened.relations.workspaceFiles.versions((w, "a.md")).map(_.row.objectPath) shouldBe
      Seq("workspaces/w/t2-0")
  }

  test("should count a workspace's own versions for its retention.versions") {
    val (storage, c, w, s1) = withDocs(Map(RetentionPolicy.VersionsProperty -> "2"))
    // Commits to another workspace don't count as its versions
    commit(c, "t3", Seq(CreateWorkspace("other", Map.empty)))
    val first = afterGrace
    c.expire(Some(RetentionPolicy(0, 1)), now = first)
    c.expire(Some(RetentionPolicy(0, 1)), now = first + 4 * day)
    c.floor.of(w) shouldBe s1
    objects(storage) shouldBe Seq("workspaces/w/t1-0", "workspaces/w/t2-0")
  }

  test("should expire by the database's policy when a property isn't a valid value") {
    for properties <- Seq(
        Map(RetentionPolicy.VersionsProperty -> "0"),
        Map(RetentionPolicy.VersionsProperty -> "-1", RetentionPolicy.DaysProperty   -> "-1"),
        Map(RetentionPolicy.VersionsProperty -> "many", RetentionPolicy.DaysProperty -> "long")
      )
    do
      val (storage, c, w, s1) = withDocs(properties)
      val first               = afterGrace
      c.expire(Some(RetentionPolicy(0, 1)), now = first)
      c.expire(Some(RetentionPolicy(0, 1)), now = first + 4 * day)
      c.floor.of(w) shouldBe s1 + 1
      objects(storage) shouldBe Seq("workspaces/w/t2-0")
  }

  test("should expire a workspace with a shorter retention than the database's") {
    val (storage, c, w, s1) = withDocs(
      Map(RetentionPolicy.DaysProperty -> "0", RetentionPolicy.VersionsProperty -> "1")
    )
    val first = afterGrace
    c.expire(Some(RetentionPolicy(30, 1)), now = first)
    c.expire(Some(RetentionPolicy(30, 1)), now = first + 4 * day)
    c.floor.of(w) shouldBe s1 + 1
    intercept[WvletLangException](CatalogExpiry.checkRetained(c, Some(w), s1, "docs"))
      .statusCode shouldBe StatusCode.VERSION_EXPIRED
    objects(storage) shouldBe Seq("workspaces/w/t2-0")
  }

  test("should keep only the latest version of a cache drive") {
    val (storage, c, w, s1) = withDocs(LogWorkspaces.withTemplate(Map("template" -> "cache")))
    val first               = afterGrace
    // The database keeps 30 days; the cache drive keeps its latest version only
    c.expire(Some(RetentionPolicy(30, 1)), now = first)
    c.expire(Some(RetentionPolicy(30, 1)), now = first + 4 * day)
    c.floor.of(w) shouldBe s1 + 1
    objects(storage) shouldBe Seq("workspaces/w/t2-0")
  }

  test("should keep a dropped workspace restorable for dropped_days") {
    val (storage, c, w, _) = withDocs(Map.empty)
    val drop               = commit(c, "t3", Seq(DropTable(w)))
    val policy             = Some(RetentionPolicy(0, 1, droppedDays = 30))
    val first              = afterGrace
    c.expire(policy, now = first)
    c.expire(policy, now = first + 4 * day)
    c.floor.of(w) shouldBe drop - 1
    objects(storage) shouldBe Seq("workspaces/w/t2-0")
    commit(c, "t4", Seq(RestoreTable(w, "docs", drop - 1)))
    c.latest.entries(w).map((p, e) => (p, e.objectPath)).toSeq shouldBe
      Seq("a.md" -> "workspaces/w/t2-0")
    LogCatalogCheck.run(storage).issues shouldBe Nil
  }

  test("should sweep a dropped workspace's objects without dropped_days") {
    val (storage, c, w, _) = withDocs(Map.empty)
    commit(c, "t3", Seq(DropTable(w)))
    val policy = Some(RetentionPolicy(0, 1, droppedDays = 0))
    val first  = afterGrace
    c.expire(policy, now = first)
    c.expire(policy, now = first + 4 * day)
    objects(storage) shouldBe Nil
  }

  test("should protect only the latest drop of a name across tables and workspaces") {
    val (_, c, w, _) = withDocs(Map.empty)
    val wsDrop       = commit(c, "t3", Seq(DropTable(w)))
    commit(c, "t4", Seq(CreateTable("docs", Seq(ColumnDef("id", "long")))))
    val t         = c.latest.tableId("docs").get
    val tableDrop = commit(c, "t5", Seq(DropTable(t)))
    val drops     = CatalogExpiry.dropped(c, c.head)
    drops.map(d => (d.id, d.workspace)) shouldBe Seq(w -> true, t -> false)
    CatalogExpiry
      .protectedDrops(drops, RetentionPolicy(), System.currentTimeMillis())
      .map(_.id) shouldBe Seq(t)
    c.expire(Some(RetentionPolicy(0, 1)), now = System.currentTimeMillis() + day)
    c.floor.of(t) shouldBe tableDrop - 1
    c.floor.of(w) shouldBe c.floor.floor
    (c.floor.floor > wsDrop) shouldBe true
  }

  private def warehouse(): LogWarehouse =
    val w = new LogWarehouse("memory", LogCatalog.create(MemoryLogStorage()))
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    w.refresh()
    w

  private def put(w: LogWarehouse, path: String, s: String): Unit =
    w.putFiles("docs", Seq(Upload(path, s.getBytes(StandardCharsets.UTF_8))))
    w.refresh()

  test("should set a workspace's retention as its properties") {
    val w = warehouse()
    w.setRetention(Some("docs"), Some(30.0), None) shouldBe RetentionPolicy(30, 1)
    w.refresh()
    val id = w.catalog.latest.tableId("docs").get
    w.catalog.latest.workspace(id).get.properties shouldBe
      Map(RetentionPolicy.DaysProperty -> "30", RetentionPolicy.VersionsProperty -> "1")
  }

  test("should restore the latest dropped workspace of a name") {
    val w = warehouse()
    put(w, "a.md", "one")
    w.dropWorkspace("docs", ifExists = false)
    w.refresh()
    w.restoresWorkspace("docs", None) shouldBe true
    w.restoreWorkspace("docs", None, None)
    w.refresh()
    w.isWorkspace("docs") shouldBe true
    String(w.readFile("docs", "a.md", w.pinnedSeq)._2, StandardCharsets.UTF_8) shouldBe "one"
    // Under another name; then no dropped workspace of the name is left
    w.dropWorkspace("docs", ifExists = false)
    w.refresh()
    w.restoreWorkspace("docs", None, Some("docs2"))
    w.refresh()
    w.isWorkspace("docs2") shouldBe true
    intercept[WvletLangException](w.restoreWorkspace("docs", None, None)).statusCode shouldBe
      StatusCode.TABLE_NOT_FOUND
  }

  test("should refuse a workspace restore that would change its files") {
    val w = warehouse()
    put(w, "a.md", "one")
    val v1 = w.catalog.head
    put(w, "a.md", "two")
    w.restoresWorkspace("docs", Some(v1)) shouldBe true
    intercept[WvletLangException](w.restoreWorkspace("docs", Some(v1), Some("old")))
      .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("should keep every version of a workspace with retention.days = inf") {
    val (storage, c, w, s1) = withDocs(Map(RetentionPolicy.DaysProperty -> "inf"))
    // Other commits move the database's floor past the workspace's versions
    commit(c, "t3", Seq(CreateWorkspace("other", Map.empty)))
    val later = System.currentTimeMillis() + 10000 * day
    c.expire(Some(RetentionPolicy(0, 1)), now = later)
    c.expire(Some(RetentionPolicy(0, 1)), now = later + 4 * day)
    (c.floor.of(w) < s1) shouldBe true
    CatalogExpiry.checkRetained(c, Some(w), s1, "docs")
    c.at(s1).entry(w, "a.md").map(_.objectPath) shouldBe Some("workspaces/w/t1-0")
    objects(storage) shouldBe Seq("workspaces/w/t1-0", "workspaces/w/t2-0")
  }

  test("should parse inf and numbers as retention days") {
    RetentionPolicy.parseDays("inf") shouldBe Some(Double.PositiveInfinity)
    RetentionPolicy.parseDays("Infinity") shouldBe Some(Double.PositiveInfinity)
    RetentionPolicy.parseDays("30") shouldBe Some(30.0)
    RetentionPolicy.parseDays("NaN") shouldBe None
    RetentionPolicy.parseDays("forever") shouldBe None
    RetentionPolicy.daysText(Double.PositiveInfinity) shouldBe "inf"
    RetentionPolicy
      .ofTable(Map(RetentionPolicy.DaysProperty -> "inf"), RetentionPolicy())
      .map(_.days) shouldBe Some(Double.PositiveInfinity)
    RetentionPolicy(Double.PositiveInfinity).toString shouldBe "inf days, 1 versions"
  }

  test("should set infinite retention on a workspace, not on the database") {
    val w = warehouse()
    w.setRetention(Some("docs"), Some(Double.PositiveInfinity), None).days shouldBe
      Double.PositiveInfinity
    w.refresh()
    val id = w.catalog.latest.tableId("docs").get
    w.catalog.latest.workspace(id).get.properties.get(RetentionPolicy.DaysProperty) shouldBe
      Some("inf")
    intercept[WvletLangException](w.setRetention(None, Some(Double.PositiveInfinity), None))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](w.setRetention(None, None, None, Some(Double.PositiveInfinity)))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should create a source workspace from its template") {
    val w = warehouse()
    w.createWorkspace("src", Map(LogWorkspaces.TemplateOption -> "source"), ifNotExists = false)
    w.refresh()
    val id = w.catalog.latest.tableId("src").get
    w.catalog.latest.workspace(id).get.properties shouldBe
      Map(
        LogMerges.MainCommitsProperty -> LogMerges.MergesOnly,
        RetentionPolicy.DaysProperty  -> "inf"
      )
    intercept[WvletLangException](
      w.createWorkspace("x", Map(LogWorkspaces.TemplateOption -> "nope"), ifNotExists = false)
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](
      w.createWorkspace("y", Map(RetentionPolicy.DaysProperty -> "forever"), ifNotExists = false)
    ).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    for versions <- Seq("0", "-1", "1.5", "all") do
      intercept[WvletLangException](
        w.createWorkspace(
          "z",
          Map(RetentionPolicy.VersionsProperty -> versions),
          ifNotExists = false
        )
      ).getMessage shouldContain "a whole number of at least 1"
    // A database that got such a value from an older version
    w.catalog.commit(Seq(CreateWorkspace("z", Map(RetentionPolicy.VersionsProperty -> "0"))))
    w.refresh()
    w.setRetention(Some("z"), None, Some(2), None).versions shouldBe 2
  }

  test("should show no restorable_until for a dropped table kept forever") {
    Seq(RetentionPolicy.DaysProperty -> "inf", RetentionPolicy.VersionsProperty -> "2").foreach {
      property =>
        val c = LogCatalog.create(MemoryLogStorage())
        commit(c, "t0", Seq(CreateTable("t", Seq(ColumnDef("id", "long")))))
        val t = c.latest.tableId("t").get
        commit(c, "t1", Seq(SetProperties(t, Map(property))))
        commit(c, "t2", Seq(DropTable(t)))
        // Years later, the table is still there to restore
        c.expire(Some(RetentionPolicy(0, 1)), now = System.currentTimeMillis() + 3000 * day)
        val rows = LogSystemTables.droppedRows(c, c.head)
        rows.size shouldBe 1
        rows.head.last shouldBe null
    }
  }

end LogCatalogWorkspaceRetentionTest
