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
package wvlet.lang.oltp.mirror

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.DeletedLogTable
import wvlet.lang.engine.catalog.lstore.FreshTable
import wvlet.lang.engine.catalog.lstore.KeyedReads
import wvlet.lang.engine.catalog.lstore.LogTable
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.lang.oltp.OltpConformance
import wvlet.lang.oltp.OltpStore
import wvlet.lang.test.LeanFixture.*
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Random

/**
  * Reads of a mirror with the store's newer changes ([[MirrorReader]], [[FreshTable]]): each has
  * the rows that the store has at the same version (`WvletFormal/Oltp/FreshRead.lean`)
  */
class FreshReadTest extends UniTest:
  import MirrorFixture.*
  import OltpConformance.*

  // The store's side of a fresh table. These tests want no scan of it, unless `few` says so
  private class Keyed(few: Boolean = false, rows: => Seq[Batch] = Nil) extends KeyedReads:
    override def name: String                          = "keyed"
    override def schema: Schema                        = MirrorFixture.schema
    override def uniqueKeys: Seq[Seq[String]]          = Seq(Seq("k"))
    override def readsFewRows(spec: ScanSpec): Boolean = few
    override def scan(spec: ScanSpec): Iterator[Batch] = rows.iterator

  private def fresh(reader: MirrorReader, to: Long): Seq[FreshTable] =
    val m = reader.open().get
    Seq(even, odd).map(t =>
      FreshTable.of("t", m.table(t.name).get, () => to, Keyed()).getOrElse(fail("No fresh table"))
    )

  private def below(x: Long): ParquetFilter = ParquetFilter.col("v") < x

  // The rows of `rows` that table `t` holds
  private def rowsIn(t: MirrorTable, rows: Seq[(Long, Long)]): Seq[(Long, Long)] = rows.filter(
    (k, _) => (k % 2 == 0) == (t.name == even.name)
  )

  // How many readings went by parts and by a row filter, which not every table offers
  private var partReads   = 0
  private var filterReads = 0

  // Every way the engine may read a table: whole, by parts, over fewer files, and by a row filter
  private def readings(t: FreshTable, x: Option[Long]): Seq[Seq[(Long, Long)]] =
    val filter = x.map(below)
    val pruned =
      filter match
        case Some(f) =>
          t.mirror match
            case _: LogTable | _: DeletedLogTable =>
              t.pruned(f)
            case _ =>
              t
        case None =>
          t
    def kept(rows: Seq[(Long, Long)])         = rows.filter((_, v) => x.forall(v < _)).sorted
    def read(s: TableSource, spec: ScanSpec)  = kept(longs(s.scan(spec)))
    def parts(s: TableSource, spec: ScanSpec) =
      s.scanSplits(spec)
        .map { p =>
          try kept(p.parts.flatMap(r => longs(r())))
          finally p.close()
        }
        .toSeq
    val byRow = filter
      .filter(_ => t.supportsRowFilter && t.canRowFilterOn("v"))
      .toSeq
      .map { f =>
        val rows = longs(pruned.scan(ScanSpec(filter = Some(f), rowFilter = Some(f))))
        rows.forall((_, v) => v < x.get) shouldBe true
        rows.sorted
      }
    val counted =
      pruned
        .scan(
          ScanSpec(
            columns = Some(Nil),
            filter = filter,
            rowFilter = filter.filter(_ => byRow.nonEmpty)
          )
        )
        .map(_.size)
        .sum
    if filter.isEmpty || byRow.nonEmpty then
      counted shouldBe read(t, ScanSpec()).size
    val byParts = parts(pruned, ScanSpec(filter = filter))
    partReads += byParts.size
    filterReads += byRow.size
    Seq(read(t, ScanSpec()), read(pruned, ScanSpec(filter = filter))) ++ byRow ++ byParts

  end readings

  test("should read what the model reads, after every cut and version") {
    val cases = fixture.objects("freshReads")
    (cases.size >= 2) shouldBe true
    cases.foreach { c =>
      val log = arr(c("log")).map(writesOf)
      arr(c("reads"))
        .map(obj)
        .groupBy(r => long(r("cut")))
        .foreach { (cut, reads) =>
          val store = OltpStore.inMemory()
          val w     = newWarehouse("fresh-model")
          val sub   = MirrorSubscriber(store, w, config)
          try
            sub.reseed(0) shouldBe true
            log.take(cut.toInt).foreach(commit(store, _))
            sub.cut()
            log.drop(cut.toInt).foreach(commit(store, _))
            val reader = MirrorReader(store, w.sibling(), config)
            reads.foreach { r =>
              val x =
                r("below") match
                  case _: JSONNull =>
                    None
                  case v =>
                    Some(long(v))
              val expected = arr(r("rows")).map(arr(_).map(long)).map(r => r(0) -> r(1))
              val tables   = fresh(reader, long(r("at"))).map(readings(_, x))
              Seq(even, odd)
                .zip(tables)
                .foreach { (t, ways) =>
                  val own = rowsIn(t, expected)
                  ways
                    .zipWithIndex
                    .foreach { (rows, i) =>
                      (cut, r("at"), x, t.name, i, rows) shouldBe (cut, r("at"), x, t.name, i, own)
                    }
                }
            }
          finally
            sub.close()
            store.close()
        }
    }
  }

  test("should read the store's rows while others commit, cut, and compact") {
    val seed   = Random.nextLong()
    val store  = OltpStore.inMemory()
    val w      = newWarehouse("fresh-concurrent")
    val sub    = MirrorSubscriber(store, w, config.withCompactAt(0.05))
    val reader = MirrorReader(store, w.sibling(), config)
    val stop   = AtomicBoolean(false)
    @volatile
    var failed: Throwable                               = null
    def run(name: String)(body: Random => Unit): Thread =
      val t = Thread(
        () =>
          val r = Random(seed + name.hashCode)
          try
            while !stop.get do
              body(r)
          catch
            case e: Throwable =>
              failed = e
        ,
        name
      )
      t.start()
      t
    try
      commit(store, (0L until 4000L).map(k => k -> Some(k)))
      sub.cut()
      val threads = Seq(
        run("writer") { r =>
          commit(
            store,
            Seq
              .fill(1 + r.nextInt(5))(r.nextInt(4200).toLong)
              .distinct
              .map(k => k -> Option.when(r.nextInt(4) > 0)(r.nextInt(5000).toLong))
          )
          Thread.sleep(0, 200000)
        },
        run("mirror")(r =>
          Thread.sleep(r.nextInt(8))
          sub.cut()
        )
      )
      val r        = Random(seed)
      val deadline = System.nanoTime() + 6000000000L
      var reads    = 0
      var newer    = 0
      partReads = 0
      filterReads = 0
      try
        while System.nanoTime() < deadline && failed == null do
          val m  = reader.open().get
          val tx = store.begin()
          try
            val at     = tx.readVersion
            val x      = Option.when(r.nextBoolean())(r.nextInt(5000).toLong)
            val tables = Seq(even, odd).map(t =>
              FreshTable.of("t", m.table(t.name).get, () => at, Keyed()).get
            )
            if m.table("even").get.version < at then
              newer += 1
            // An expired log would send the read to the store, which Keyed doesn't have
            if Seq("even", "odd").forall(m.table(_).get.changes(at).isDefined) then
              reads += 1
              val expected = storeRows(store, at).filter((_, v) => x.forall(v < _))
              Seq(even, odd)
                .zip(tables.map(readings(_, x)))
                .foreach { (t, ways) =>
                  val own = rowsIn(t, expected)
                  ways
                    .zipWithIndex
                    .foreach { (rows, i) =>
                      if rows != own then
                        fail(
                          s"Seed ${seed}: at ${at}, below ${x}, reading ${i} of ${t
                              .name} lacks ${own.diff(rows).take(5)} and has ${rows
                              .diff(own)
                              .take(5)}"
                        )
                    }
                }
          finally
            tx.rollback()
          end try
      finally
        stop.set(true)
        threads.foreach(_.join())
      end try
      if failed != null then
        throw failed
      info(
        s"${reads} reads, ${newer} of them newer than the mirror, ${partReads} readings by parts, " +
          s"${filterReads} by a row filter"
      )
      (reads > 10) shouldBe true
      (newer > 0) shouldBe true
      (partReads > 0) shouldBe true
      (filterReads > 0) shouldBe true
    finally
      stop.set(true)
      sub.close()
      store.close()
    end try
  }

  test("should not use a mirror whose files are gone") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("fresh-gone")
    val sub   = MirrorSubscriber(store, w, config)
    try
      commit(store, Seq(2L -> Some(1L)))
      sub.cut()
      def fresh = MirrorReader(store, w.sibling(), config)
        .open()
        .flatMap(_.table("even"))
        .flatMap(FreshTable.of("t", _, () => 1L, Keyed()))
      fresh.isDefined shouldBe true
      val files = w.table("even").asInstanceOf[LogTable].logFiles
      files.size shouldBe 1
      val file = IOPath.parse(files.head.path)
      FileSystem.exists(file) shouldBe true
      FileSystem.delete(file)
      fresh shouldBe None
    finally
      sub.close()
      store.close()
  }

  test("should leave the read to the store when the mirror can't serve it") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("fresh-fallback")
    val sub   = MirrorSubscriber(store, w, config)
    try
      (1 to 5).foreach(i => commit(store, Seq(2L * i -> Some(i.toLong))))
      sub.cut() shouldBe Some(5L)
      (1 to 5).foreach(i => commit(store, Seq(2L * i -> None)))
      val reader = MirrorReader(store, w.sibling(), config)
      val table  = reader.open().get.table("EVEN").get
      table.version shouldBe 5L
      // Older than the mirror
      table.changes(4) shouldBe None
      table.changes(5).map(_.isEmpty) shouldBe Some(true)
      table.changes(10).map(c => (c.keys.size, c.rows.size)) shouldBe Some((5, 0))
      // The next cut has them, and an older statement reads them again
      reader.release(10)
      table.changes(10).map(_.keys.size) shouldBe Some(5)
      // Too many to hold
      MirrorReader(store, w.sibling(), config, maxBytes = 4)
        .open()
        .get
        .table("even")
        .get
        .changes(10) shouldBe None
      reader.open().get.table("other").isEmpty shouldBe true
      val rows = Seq(
        wvlet
          .lang
          .engine
          .incremental
          .ZSet
          .batchOf(schema, Seq(IndexedSeq(7L, 7L), IndexedSeq(8L, 9L)))
      )
      // The store's rows still pass the row filter that the engine leaves to the source
      val spec = ScanSpec(columns = Some(Seq("v", "k")), rowFilter = Some(below(8)))
      Seq(
        FreshTable.of("t", table, () => 4L, Keyed(rows = rows)).get,
        FreshTable.of("t", table, () => 10L, Keyed(few = true, rows = rows)).get
      ).foreach { t =>
        longs(t.scan(spec)) shouldBe Seq(7L -> 7L)
        t.scanSplits(spec).isEmpty shouldBe true
      }
    finally
      sub.close()
      store.close()
    end try
  }

end FreshReadTest
