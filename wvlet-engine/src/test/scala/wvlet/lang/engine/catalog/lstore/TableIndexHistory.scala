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
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.IndexFiles
import wvlet.uni.io.FileSystem
import wvlet.uni.test.Assertions

import scala.util.Random

/**
  * A random history of the tables of one database that declare an index of `kind`: appends,
  * upserts, rewrites, restores, clones, column changes, declarations, and builds. A subclass gives
  * the values of the columns that the index covers
  */
abstract class TableIndexHistory(val kind: TableIndex, schema: Schema, seed: Int)
    extends Assertions:
  import TableIndexHistory.*

  protected def isIndexable(f: Field): Boolean
  protected def addedColumn(name: String): Field

  /** A random value of a column that isn't `id` */
  protected def value(f: Field): Any

  /** Declares an index on some of the columns that it can cover */
  protected def create(table: String, columns: Seq[String]): Unit

  /** Drops some or all indexes of a table that may have none */
  protected def drop(table: String): Unit = w.dropIndex(kind, table)

  val random      = Random(seed)
  val w           = newWarehouse()
  private var ids = 0L
  var tables      = Set("t")

  // Rows for the columns that the table has now
  private def rows(table: String, n: Int): (Schema, Seq[Batch]) =
    val s = Schema(w.table(table).schema.fields.map(f => Field(f.name, f.ptype)))
    s ->
      batch(
        s,
        Seq.fill(n) {
          ids += 1
          s.fields
            .map(f =>
              if f.ptype == PType.Int64 then
                random.nextLong(ids) + 1
              else
                value(f)
            )
        }
      )

  w.replace(
    "t",
    schema,
    batch(
      schema,
      Seq(
        schema
          .fields
          .map(f =>
            if f.ptype == PType.Int64 then
              1L
            else
              value(f)
          )
      )
    )
  )

  w.refresh()

  def step(n: Int): Unit =
    val table   = tables.toSeq.sorted.apply(random.nextInt(tables.size))
    val current = w.table(table).schema
    val columns = current.fields.filter(isIndexable).map(_.name)
    random.nextInt(15) match
      case 0 | 1 | 2 =>
        val (s, b) = rows(table, 1 + random.nextInt(40))
        w.append(table, s, b)
      case 3 | 4 =>
        val (s, b) = rows(table, 1 + random.nextInt(5))
        val keys   = b.map(_.select(Array(s.names.indexOf("id"))))
        w.upsertByKey(table, s, Seq("id"), keys, b)
      case 5 =>
        val (s, b) = rows(table, 5)
        w.replace(table, s, b)
      case 6 =>
        w.rewriteFiles(table)
      case 7 =>
        val v = w.catalog.latest
        val c = v.change(v.tableId(table).get).map(_.lastFileChangeSeq).getOrElse(v.seq)
        try
          w.restoreTable(table, Some(c - 1 - random.nextInt(3)), None)
        catch
          // The table didn't exist yet, or the version has expired
          case e: WvletLangException =>
            Set(StatusCode.VERSION_EXPIRED, StatusCode.TABLE_NOT_FOUND, StatusCode.INVALID_ARGUMENT)
              .contains(e.statusCode) shouldBe true
      case 8 if tables.size < 3 =>
        val name = s"c${n}"
        w.cloneTable(name, table, None)
        tables += name
      case 9 =>
        val change =
          if random.nextBoolean() then
            TableAlteration.RenameColumn(columns.head, s"r${n}")
          else if columns.size > 1 then
            TableAlteration.DropColumn(columns(random.nextInt(columns.size)))
          else
            TableAlteration.AddColumn(addedColumn(s"a${n}"))
        w.alter(table, Seq(change), () => Nil, rewriteFiles = false)
      case 10 | 11 =>
        create(table, columns)
      case 12 =>
        drop(table)
      case 13 =>
        val id = w.catalog.latest.tableId(table).get
        val v  = w.catalog.latest
        if kind.of(v.table(id).get.properties, v.schema(id)).nonEmpty then
          w.buildIndex(kind, table, rebuild = random.nextInt(3) == 0)
      case _ =>
        w.buildNewIndex(kind, table)
    end match
    w.refresh()

  end step

  /** The live files of all branches */
  def live: Set[String] = (w.catalog.branches.map(_.name) :+ "main")
    .flatMap { b =>
      val v = w.catalog.onBranch(b).latest
      v.tables.flatMap((id, _) => v.files(id)).map(_._2.file.path)
    }
    .toSet

  /** The segments there are of the declared indexes of the live files of all branches */
  def declaredSegments: Set[String] = (w.catalog.branches.map(_.name) :+ "main")
    .flatMap { b =>
      val v = w.catalog.onBranch(b).latest
      v.tables
        .flatMap { (id, row) =>
          val settings = kind.declared(row.properties)
          v.files(id).flatMap((_, f) => settings.flatMap(IndexFiles.pathOf(f.file.path, _)))
        }
    }
    .toSet
    .intersect(TableIndexHistory.indexFiles(w).toSet)

end TableIndexHistory

object TableIndexHistory extends Assertions:
  /** The histories a run replays: 16, or those of `LSTORE_INDEX_SEEDS`, such as `0-499` */
  def seeds: IndexedSeq[Int] =
    sys.env.get("LSTORE_INDEX_SEEDS").map(_.split("-").map(_.toInt)) match
      case Some(bounds) =>
        bounds.head to bounds.last
      case None =>
        0 until 16

  // Created before threads make folders in it: uni on Scala Native can fail when two threads create
  // the same parent
  private lazy val parent: String =
    val dir = "target/engine-lstore-index"
    FileSystem.createDirectoryIfNotExists(dir)
    dir

  private def newRoot(): String = s"${parent}/${System.nanoTime()}-${Random.nextInt(1000000)}"

  def newWarehouse(): LogWarehouse = LogWarehouse(newRoot())

  /** A database whose files have the smallest row groups that the writer makes, of about 4 MB */
  def newWarehouseOfSmallRowGroups(): LogWarehouse =
    val root = newRoot()
    new LogWarehouse(root, LogWarehouse.openOrCreate(root), rowGroupRows = Some(1))

  /** A text of 300 characters that hardly compresses, to fill row groups with few rows */
  def filler(random: Random): String =
    // Not random.alphanumeric: the garbage of its lazy list spreads the kept strings over the whole
    // heap on Scala Native, whose GC doesn't move objects, and leaves no room for large arrays
    String(Array.fill(300)(FillerChars.charAt(random.nextInt(FillerChars.length))))

  private final val FillerChars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"

  /** The number of row groups of each live data file of a table */
  def rowGroupsOf(w: LogWarehouse, table: String): Seq[Int] = liveFiles(w, table).map(f =>
    ParquetSource("f", s"${w.root}/${f}").selectedRowGroups(ScanSpec()).size
  )

  def batch(schema: Schema, rows: Seq[Seq[Any]]): Seq[Batch] = Seq(
    Batch(
      schema
        .fields
        .indices
        .map(i => Vec.fromValues(schema.fields(i).ptype, rows.map(_(i))))
        .toArray,
      rows.size
    )
  )

  def indexFiles(w: LogWarehouse): Seq[String] = w
    .catalog
    .database
    .list(IndexFiles.Folder, limit = Int.MaxValue)

  /** Every live data file of a table on the current branch */
  def liveFiles(w: LogWarehouse, table: String): Seq[String] =
    val v = w.catalog.latest
    v.files(v.tableId(table).get).map(_._2.file.path)

  /**
    * Replays the history of each seed, with branches and expiry. After each step `check` compares
    * every index file with its data file, and returns the data files that have one. Garbage
    * collection must keep those of live files, and leave none of files that are gone. Returns the
    * number of index files checked
    */
  def replay[H <: TableIndexHistory](seeds: IndexedSeq[Int])(history: Int => H)(
      check: (H, String) => Set[String]
  ): Int =
    val total = java.util.concurrent.atomic.AtomicInteger()
    TaskRunner.inParallel(TaskRunner.default, seeds.size) { i =>
      val seed  = seeds(i)
      var built = 0
      val h     = history(seed)
      val w     = h.w
      for n <- 1 to 40 do
        val at = s"seed ${seed}, step ${n}"
        if n == 20 then
          w.catalog.createBranch("dev")
        if n > 20 && h.random.nextInt(6) == 0 then
          w.useBranch(
            if w.branch == "main" then
              "dev"
            else
              "main"
          )
          w.refresh()
          h.tables = w.catalog.latest.tables.map(_._2.name).toSet
        h.step(n)
        val before = check(h, at)
        if h.random.nextInt(8) == 0 then
          val soon = h.random.nextBoolean()
          val now  =
            System.currentTimeMillis() + (
              if soon then
                1000L
              else
                2 * LogStorage.GraceMillis
            )
          val declared = h.declaredSegments
          w.catalog.expire(Some(RetentionPolicy(0, 1 + h.random.nextInt(2), 0)), now)
          w.refresh()
          val storage = w.catalog.database
          val after   = indexFiles(w).flatMap(IndexFiles.parse(_).map(_._1)).toSet
          (at, after.filter(storage.info(_).isEmpty)) shouldBe (at, Set.empty)
          (at, declared -- indexFiles(w)) shouldBe (at, Set.empty)
          // Declarations only matter after the grace period
          if soon then
            (at, (before & h.live) -- after) shouldBe (at, Set.empty)
        built += before.size
        val v = w.catalog.latest
        h.tables
          .foreach { t =>
            val id = v.tableId(t).get
            h.kind
              .of(v.table(id).get.properties, v.schema(id))
              .foreach { settings =>
                if h.random.nextInt(4) == 0 then
                  w.buildIndex(h.kind, t)
                  val named = indexFiles(w).toSet
                  liveFiles(w, t)
                    .flatMap(IndexFiles.pathOf(_, settings))
                    .filterNot(named.contains) shouldBe Nil
                  w.buildIndex(h.kind, t).built shouldBe 0
              }
          }
      end for
      w.checkNow().issues shouldBe Nil
      total.addAndGet(built)
    }
    total.get

  end replay

end TableIndexHistory
