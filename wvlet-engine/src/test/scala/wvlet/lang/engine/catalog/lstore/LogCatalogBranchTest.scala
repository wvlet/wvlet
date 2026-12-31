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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

/** Branches of a catalog: a fork reads its parent up to the fork version and has its own log */
class LogCatalogBranchTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val cols = Seq(ColumnDef("id", "int"))

  private def file(path: String): DataFile = DataFile(path, 1, 10, Nil)

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def paths(v: CatalogView, name: String): Seq[String] =
    v.tableNamed(name).toSeq.flatMap((id, _) => v.files(id).map(_._2.file.path)).sorted

  test("should keep the commits of a branch and of its parent apart") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    committed(
      main.commit(Seq(CreateTable("t", cols), AddFiles(LogId.created(0), 1, Seq(file("data/1")))))
    )
    val t = main.latest.tableId("t").get
    main.createBranch("exp").forkSeq shouldBe 1L
    val exp = main.onBranch("exp")
    exp.branch shouldBe "exp"
    exp.id shouldBe main.id

    committed(exp.commit(Seq(AddFiles(t, 1, Seq(file("data/2")))))) shouldBe 2L
    committed(main.commit(Seq(AddFiles(t, 1, Seq(file("data/3")))))) shouldBe 2L
    paths(exp.latest, "t") shouldBe Seq("data/1", "data/2")
    paths(main.latest, "t") shouldBe Seq("data/1", "data/3")
    paths(exp.at(1), "t") shouldBe Seq("data/1")

    // The branch's log starts after the fork version; nothing of main's is copied
    storage.list("branches/").count(_.contains("/log/")) shouldBe 1
    storage.list("log/").size shouldBe 2

    // Another process sees the same branch
    val other = LogCatalog.open(storage, branch = "exp")
    paths(other.latest, "t") shouldBe Seq("data/1", "data/2")
  }

  test("should fork a branch from a branch at an older version") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    committed(main.commit(Seq(CreateTable("a", cols))))
    committed(main.commit(Seq(CreateTable("b", cols))))
    val old = main.onBranch(main.createBranch("old", Some(1)).name)
    old.head shouldBe 1L
    committed(old.commit(Seq(CreateTable("c", cols))))
    old.createBranch("sub")
    val sub = old.onBranch("sub")
    sub.latest.tables.map(_._2.name).toSeq.sorted shouldBe Seq("a", "c")
    main.latest.tables.map(_._2.name).toSeq.sorted shouldBe Seq("a", "b")

    intercept[WvletLangException](main.createBranch("late", Some(9))).getMessage shouldContain
      "Version 9"
    intercept[WvletLangException](main.createBranch("old")).getMessage shouldContain "exists"
    intercept[WvletLangException](main.createBranch("Bad-Name")).getMessage shouldContain
      "Invalid branch name"
    intercept[WvletLangException](main.dropBranch("old")).getMessage shouldContain "sub"
    intercept[WvletLangException](main.dropBranch("main"))
    main.branches.map(b => (b.name, b.parent, b.forkSeq)).sortBy(_._1) shouldBe
      Seq(("old", "main", 1L), ("sub", "old", 2L))
  }

  test("should start a re-created branch empty") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    main.createBranch("exp")
    committed(main.onBranch("exp").commit(Seq(CreateTable("t", cols))))
    main.dropBranch("exp")
    intercept[WvletLangException](main.onBranch("exp")).getMessage shouldContain "not found"
    main.createBranch("exp")
    main.onBranch("exp").latest.tables.isEmpty shouldBe true
    committed(main.onBranch("exp").commit(Seq(CreateTable("u", cols)))) shouldBe 1L
  }

  test("should refuse a branch of a branch that was dropped and created again meanwhile") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    main.createBranch("exp")
    val exp = main.onBranch("exp")
    committed(exp.commit(Seq(CreateTable("t", cols))))
    val other = LogCatalog.open(storage)
    other.dropBranch("exp")
    other.createBranch("exp")
    intercept[WvletLangException](exp.createBranch("child")).getMessage shouldContain
      "dropped and created again"
    main.branches.map(_.name) shouldBe Seq("exp")
  }

  test("should stage and resume changes on their own branch") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    main.createBranch("exp")
    val exp = main.onBranch("exp")
    val tx  = exp.begin()
    tx.branch shouldBe "exp"
    tx.stage(Seq(CreateTable("t", cols)))
    intercept[WvletLangException](StagedChanges.resume(main, tx.txId)).getMessage shouldContain
      "branch exp"
    committed(StagedChanges.resume(LogCatalog.open(storage, branch = "exp"), tx.txId).commit())
    exp.latest.tableNamed("t").isDefined shouldBe true
    main.latest.tableNamed("t") shouldBe None
  }

  test("should refuse to write a branch's inherited versions") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    committed(main.commit(Seq(CreateTable("t", cols))))
    main.createBranch("exp")
    val branchStorage = LogBranches.storage(storage, "exp")
    intercept[WvletLangException](branchStorage.putIfAbsent(LogStorage.logPath(1), Array[Byte]()))
    branchStorage.list("log/").map(LogStorage.seqOf) shouldBe Seq(1L)
  }

end LogCatalogBranchTest
