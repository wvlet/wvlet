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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.Expiry
import wvlet.lang.engine.catalog.lstore.LogId
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.OltpMirror
import wvlet.lang.engine.catalog.lstore.RewriteOptions
import wvlet.lang.engine.catalog.lstore.TableIndex
import wvlet.lang.engine.catalog.lstore.TableRewrite
import wvlet.lang.engine.catalog.lstore.TableRow
import wvlet.lang.engine.catalog.lstore.TextIndexes
import wvlet.lang.engine.catalog.lstore.VectorIndexes
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.vector.Batch
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.Transaction
import wvlet.lang.oltp.TxnRecord
import wvlet.uni.log.LogSupport

import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Mirrors tables of an OLTP store into an L-Store database in batches
  * (plans/2026-12-13-oltp-m3-lstore-mirror.md). Each [[cut]] applies the whole transactions after
  * the mirror's version up to the store's latest version V as one L-Store commit: per table the
  * batch changed, a delete file of the changed keys and a file of their new rows (merge-on-read;
  * [[compactIfDue]] then folds the delete files in once they grow, on the subscriber's own thread
  * with [[MirrorConfig.backgroundCompaction]]), `wvlet.oltp.version` = V on every mirrored table,
  * and `oltp:<source id>` = V in the commit's `reads`, under L-Store's `oltp_mirror` commit rule.
  * The mirror's version is the store's pin `mirror:<source id>`, so the log keeps the changes the
  * next cut reads.
  *
  * A cut also declares the tables' configured indexes ([[MirrorTable.textIndex]],
  * [[MirrorTable.vectorIndexes]]), in its own commit: the commit rule accepts a property only with
  * a newer version. The files a cut adds, and all files after a new declaration, get their index
  * segments after it, on the same thread as the compactions ([[buildIndexes]]); until then,
  * searches scan them.
  *
  * Only one subscriber of a source should run, but a second one, or a retry after an unknown commit
  * result, can't break the mirror: the commit rule rejects a cut at or below the mirror's version,
  * and a cut built from an older version is still exact (`WvletFormal/Oltp/Mirror.lean`).
  *
  * A cut follows the store only while the store has the mirror's history: each table's version has
  * a mark (`wvlet.oltp.mark`), which the store must have at that version too ([[mismatch]]). A
  * store that was replaced by an older copy of itself doesn't, once it commits. The cut then fails,
  * and [[rebuild]] seeds the mirror from the store again.
  *
  * [[close]] stops the thread of the compactions and index builds.
  */
class MirrorSubscriber(store: OltpStore, warehouse: LogWarehouse, val config: MirrorConfig)
    extends AutoCloseable
    with LogSupport:
  import MirrorSubscriber.*

  /** The store's pin that keeps the log after the mirror's version */
  val pinName: String = pinOf(config.sourceId)

  private val readsKey = OltpMirror.readsKey(config.sourceId)

  // Background compactions and index builds work through their own warehouse: a compaction must not
  // stage into the transaction block of a cut running at the same time, and a build does nothing
  // while its warehouse has a block open
  private lazy val compactionWarehouse = warehouse.sibling()
  private val compactionLock           = Object()
  private var compactor                = Option.empty[ExecutorService]
  private var compactionQueued         = false
  private var closed                   = false
  @volatile
  private var indexesChecked = false

  /** Whether the thread of the compactions and index builds was started */
  private[mirror] def isBackgroundStarted: Boolean = compactionLock.synchronized(
    compactor.isDefined
  )

  // Called with each background compaction that rewrote files and its time in milliseconds
  @volatile
  private[mirror] var onBackgroundCompaction: (Seq[TableRewrite], Long) => Unit = (_, _) => ()

  /**
    * The OLTP version the mirror holds: the `wvlet.oltp.version` of its tables, or None while a
    * table isn't in L-Store yet
    */
  def version: Option[Long] =
    val vs = config.tables.map(t => versionOf(t))
    if vs.forall(_.isDefined) then
      vs.flatten.minOption
    else
      None

  private def versionOf(t: MirrorTable): Option[Long] = held(t).map(_.version)

  // What L-Store has of the table, or None when it isn't mirrored yet
  private def held(t: MirrorTable): Option[Held] = warehouse
    .catalog
    .latest
    .tableNamed(t.name)
    .flatMap { (id, row) =>
      OltpMirror
        .mirrorOf(row.properties)
        .collect { case (config.sourceId, Some(v)) =>
          Held(id, v, OltpMirror.markOf(row.properties))
        }
    }

  /**
    * Why the mirror can't follow the store, if it can't: a table is at a version of another
    * history, as after the store was replaced by an older copy of itself
    */
  def mismatch: Option[String] = mismatchIn(config.tables.map(t => t -> held(t)))

  private def mismatchIn(tables: Seq[(MirrorTable, Option[Held])]): Option[String] = tables
    .iterator
    .flatMap((t, h) => h.flatMap(mismatchOf(t, _)))
    .nextOption()

  private def mismatchOf(t: MirrorTable, h: Held): Option[String] =
    Option.when(!store.markAt(h.version).contains(h.mark)) {
      val last = store.currentVersion
      val what =
        if h.version > last then
          s"table ${t.name} is at version ${h.version}, ahead of the store at ${last}"
        else
          s"table ${t.name} is at version ${h.version} of another history"
      val split =
        store
          .lastVersionOf(h.mark)
          .fold("The store was probably replaced by an older copy.") { v =>
            s"This store's history split from it after version ${v}, so the store was probably " +
              "replaced by an older copy."
          }
      s"Mirror '${config.sourceId}' can't follow this store: ${what}. ${split}"
    }

  // The tables as L-Store has them, all of which must have the store's history
  private def readTables(): Seq[(MirrorTable, Option[Held])] =
    val tables = config.tables.map(t => t -> held(t))
    mismatchIn(tables).foreach { reason =>
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(
          s"${reason} Rebuild the mirror from this store, or connect the store that the mirror " +
            "followed."
        )
    }
    tables

  /**
    * Re-pins the log at the mirror's version, as after a restart of the store. Fails on a
    * [[mismatch]], since later cuts would mix the two histories
    */
  def resume(): Option[Long] =
    readTables()
    val v = version
    v.foreach(store.pin(pinName, _))
    v

  /**
    * Applies the store's changes up to its latest version in one L-Store commit and moves the pin.
    * Returns the version committed, or None when the mirror is already there.
    */
  def cut(): Option[Long] = cutAt(store.currentVersion)

  /**
    * Applies the store's changes up to committed version `to`. A mirror more than
    * [[MirrorConfig.maxCatchUpVersions]] versions behind catches up in several L-Store commits;
    * each moves the pin, so a restart resumes from the last one.
    */
  def cutAt(to: Long): Option[Long] =
    var landed = false
    val result =
      try
        cutsTo(to) {
          landed = true
        }
      catch
        case NonFatal(e) if landed =>
          // The earlier commits of a catch-up stay
          try
            afterCuts(landed)
          catch
            case NonFatal(d) =>
              e.addSuppressed(d)
          throw e
    afterCuts(landed)
    result

  end cutAt

  // Commits the cuts up to `to`, and calls `onLanded` after each
  private def cutsTo(to: Long)(onLanded: => Unit): Option[Long] =
    var attempt = 0
    var result  = Option.empty[Long]
    var done    = false
    while !done do
      refresh()
      config.tables.foreach(checkSource)
      val tables = readTables().map((t, h) => t -> h.map(_.version))
      val from   = tables.flatMap(_._2).minOption
      if tables.forall(_._2.exists(_ >= to)) then
        // A try whose result was unknown may have landed
        if attempt > 0 then
          result = Some(to)
          onLanded
        // The pin may be gone, as after the mirror was turned off and on again
        if store.pinned.get(pinName).forall(_ < to) then
          store.pin(pinName, to)
        done = true
      else
        val step   = from.fold(to)(f => f + config.maxCatchUpVersions.min(to - f))
        val landed =
          if from.isEmpty then
            Option.when(pinAndReseed(to))(to)
          else
            try
              Option.when(applyBatch(from.get, step))(step)
            catch
              case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
                warn(s"The log no longer holds the changes after ${from.get}: re-seeding at ${to}")
                Option.when(pinAndReseed(to))(to)
        landed match
          case Some(v) =>
            result = Some(v)
            onLanded
            store.pin(pinName, v)
            attempt = 0
            done = v >= to
          case None =>
            attempt += 1
            if attempt > config.maxRetries then
              throw StatusCode
                .COMMIT_CONFLICT
                .newException(
                  s"The mirror of OLTP source ${config
                      .sourceId} could not commit version ${step} " + s"after ${attempt} tries"
                )
      end if
    end while
    result

  end cutsTo

  // Compacts and builds indexes once per call, so once for a catch-up of several cuts. The first
  // call builds indexes even if no cut landed: a stop may have come between a cut and its build
  private def afterCuts(landed: Boolean): Unit =
    val build = (landed || !indexesChecked) && indexedTables(warehouse).nonEmpty
    indexesChecked = true
    if build || landed && config.compactAt.isDefined then
      if config.backgroundCompaction then
        scheduleCompaction()
      else
        compactIfDue()
        buildIndexes()

  /**
    * Commits the changes after `from` up to `to` as one batch: a delete file of the changed keys
    * and a file of their new rows per table the changes touch (a keyed rewrite of its files with
    * [[MirrorConfig.copyOnWrite]]), and a snapshot at `to` of mirrored tables L-Store doesn't have
    * yet, or has with other columns. Returns whether the commit landed; L-Store rejects it when the
    * mirror is at `to` or past it.
    */
  private[mirror] def applyBatch(from: Long, to: Long): Boolean =
    // Read once, so that the commit records what was compared with the store
    val tables = readTables()
    // A mirror read at `from` is already past a cut below it, and a mirror whose every table is at
    // `to` or past it has nothing to commit
    def seedsATable = tables.exists((t, h) =>
      h.forall(_.version < to) && (h.isEmpty || !warehouse.hasColumns(t.name, t.schema))
    )
    if to < from || tables.forall(_._2.exists(_.version >= to)) then
      false
    else if seedsATable then
      holding(to)(applyChanges(tables, from, to))
    else
      applyChanges(tables, from, to)

  end applyBatch

  private def applyChanges(
      tables: Seq[(MirrorTable, Option[Held])],
      from: Long,
      to: Long
  ): Boolean =
    val changes = netChanges(store.changes(from, to))
    commit(
      to,
      tables.collect {
        case (_, Some(h)) if h.version < to =>
          h
      }
    ) {
      tables.foreach { (t, h) =>
        h.map(_.version) match
          case Some(v) if v >= to =>
          // Already past this cut, as after a cut of fewer tables
          case Some(v) if !warehouse.hasColumns(t.name, t.schema) =>
            info(
              s"The columns of table ${t.name} changed since version ${v} of the mirror of " +
                s"${config.sourceId}: copying the whole table again"
            )
            seed(t, to)
          case Some(_) =>
            changes
              .get(t.name)
              .foreach(c =>
                if config.copyOnWrite then
                  rewrite(t, c)
                else
                  upsert(t, c)
              )
            warehouse.setProperties(t.name, properties(to))
            declareIndexes(t)
          case None =>
            seed(t, to)
      }
    }

  end applyChanges

  // Pins first: a seed of a large table takes long, and the next cut needs the changes since `to`
  private def pinAndReseed(to: Long): Boolean =
    store.pin(pinName, to)
    reseed(to)

  /** Commits every mirrored table as the store's snapshot at `to`; whether it landed */
  private[mirror] def reseed(to: Long): Boolean =
    val tables = readTables()
    holding(to)(commit(to, tables.flatMap(_._2))(config.tables.foreach(seed(_, to))))

  // Keeps version `to` readable, or a compaction could drop it between the copies of two tables
  private def holding[A](to: Long)(body: => A): A =
    val snapshot = store.beginAt(to, Isolation.SI)
    try body
    finally snapshot.rollback()

  /**
    * Replaces the mirrored tables by new ones with the store's rows at its latest version, in one
    * commit, whatever version and history they are at. For a mirror that can't follow its store any
    * more ([[mismatch]]). Returns the version committed.
    *
    * The new tables keep the properties and the indexes of the old ones, whose versions stay
    * readable by version until they expire. Whoever follows the changes of a table has to start
    * over with the new one. Fails when a table isn't a mirror of this source.
    */
  def rebuild(): Long = rebuildAt(store.currentVersion)

  /** Rebuilds as [[rebuild]] does, with the store's rows at `to` */
  private[mirror] def rebuildAt(to: Long): Long =
    holding(to) {
      // Before the pin, which would keep the log from being truncated for a mirror that isn't there
      refresh()
      mirrored()
      // A lower pin stays until the copy lands, since the old tables still need its changes
      if store.pinned.get(pinName).forall(_ > to) then
        store.pin(pinName, to)
      dropAndSeed(to)
    }
    store.pin(pinName, to)
    afterCuts(landed = true)
    to

  private def dropAndSeed(to: Long): Unit =
    var attempt = 0
    var done    = false
    while !done do
      refresh()
      val view   = warehouse.catalog.latest
      val old    = mirrored()
      val landed =
        commit(to, Nil) {
          old.foreach((t, _, _) => warehouse.drop(t.name))
          config.tables.foreach(seed(_, to))
          old.foreach { (t, id, row) =>
            // An index names its columns by ids, which the new table assigns again
            val kept = row
              .properties
              .filterNot((k, _) => k.startsWith("wvlet.oltp.") || k.startsWith("index."))
            if kept.nonEmpty then
              warehouse.setProperties(t.name, kept)
            keepIndexes(t, view.schema(id).map((c, column) => c -> column.name).toMap, row)
            TableIndex
              .all
              .filter(k => !configured(t).contains(k) && k.isUnknown(row.properties))
              .foreach(k =>
                warn(
                  s"The new table ${t.name} lacks a ${k.kind} index that this build doesn't know"
                )
              )
          }
        }
      if landed then
        done = true
      else
        attempt += 1
        if attempt > config.maxRetries then
          throw StatusCode
            .COMMIT_CONFLICT
            .newException(
              s"The mirror of OLTP source ${config.sourceId} could not be rebuilt after " +
                s"${attempt} tries"
            )
    end while

  end dropAndSeed

  // The tables that the database has now. Fails when one isn't a mirror of this source
  private def mirrored(): Seq[(MirrorTable, LogId, TableRow)] =
    val view = warehouse.catalog.latest
    val old  = config.tables.flatMap(t => view.tableNamed(t.name).map((id, row) => (t, id, row)))
    old.foreach { (t, _, row) =>
      if !OltpMirror.mirrorOf(row.properties).exists(_._1 == config.sourceId) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Table ${t.name} is not mirrored from OLTP source ${config.sourceId}")
    }
    old

  private def refresh(): Unit = warehouse.refresh()

  // A table another source mirrors would reject every cut, and one that isn't mirrored is somebody's
  // own
  private def checkSource(t: MirrorTable): Unit = warehouse
    .catalog
    .latest
    .tableNamed(t.name)
    .foreach { (_, row) =>
      OltpMirror.mirrorOf(row.properties) match
        case Some((source, _)) if source != config.sourceId =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Table ${t.name} is mirrored from OLTP source ${source}, not ${config.sourceId}"
            )
        case None if !config.replaceExisting =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"The database has a table ${t.name} that isn't mirrored from OLTP source " +
                s"${config.sourceId}. Rename or drop it, or mirror into another database."
            )
        case _ =>
    }

  private def properties(version: Long): Map[String, String] =
    Map(
      OltpMirror.sourceProperty  -> config.sourceId,
      OltpMirror.versionProperty -> version.toString
    ) ++ store.markAt(version).filter(_ != 0).map(m => OltpMirror.markProperty -> m.toString)

  // Runs `body` in one transaction block that records the version and what it read of the tables it
  // writes, and commits it
  private def commit(to: Long, read: Seq[Held])(body: => Unit): Boolean =
    warehouse.beginTransaction()
    try
      body
      warehouse.recordReads(
        Map(readsKey -> to) ++ read.flatMap(h => OltpMirror.baseReads(h.table, h.version, h.mark))
      )
    catch
      case e: Throwable =>
        try
          warehouse.endTransaction(publish = false)
        catch
          case d: Throwable =>
            e.addSuppressed(d)
        throw e
    try
      warehouse.endTransaction(publish = true)
      true
    catch
      case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
        debug(s"The cut at ${to} of ${config.sourceId} did not commit: ${e.getMessage}")
        false
      case e: WvletLangException if e.statusCode == StatusCode.UNEXPECTED_STATE =>
        // The commit may have landed; the caller re-reads the mirror's version
        warn(s"The cut at ${to} of ${config.sourceId} has an unknown result: ${e.getMessage}")
        false

  // The last write of each key, per table
  private def netChanges(
      records: IndexedSeq[TxnRecord]
  ): Map[String, mutable.LinkedHashMap[Bytes, Option[Bytes]]] =
    val out = mutable.LinkedHashMap.empty[String, mutable.LinkedHashMap[Bytes, Option[Bytes]]]
    records.foreach { r =>
      r.writes
        .foreach { w =>
          config
            .tables
            .find(_.holds(w.key))
            .foreach { t =>
              out.getOrElseUpdate(t.name, mutable.LinkedHashMap.empty)(t.primaryKey(w.key)) =
                w.value
            }
        }
    }
    out.toMap

  // Replaces the table with the store's rows at `to`
  private def seed(t: MirrorTable, to: Long): Unit =
    val view = warehouse.catalog.latest
    // Of a table that this commit doesn't drop
    val old = view
      .tableNamed(t.name)
      .filter(_ => !warehouse.hasColumns(t.name, t.schema))
      .filter((_, row) => TableIndex.all.exists(_.declared(row.properties).nonEmpty))
    val tx = store.beginAt(to, Isolation.SI)
    try warehouse.replaceColumns(t.name, t.schema, SeedBatches(tx, t), properties(to))
    finally tx.rollback()
    old.foreach((id, row) =>
      keepIndexes(t, view.schema(id).map((c, column) => c -> column.name).toMap, row)
    )
    declareIndexes(t)

  // The kinds of indexes that the settings of `t` declare or remove
  private def configured(t: MirrorTable): Set[TableIndex] =
    t.textIndex.map(_ => TextIndexes).toSet[TableIndex] ++ t.vectorIndexes.map(_ => VectorIndexes)

  /**
    * Declares the indexes of the replaced table `old` on the new columns of `t` with the same
    * names, as an index names its columns by ids, which are new too. `names` are the old columns'
    * names by id. A setting wins over what the old table declares
    */
  private def keepIndexes(t: MirrorTable, names: Map[Int, String], old: TableRow): Unit =
    val kept = names.filter((_, n) => t.schema.fields.exists(_.name.equalsIgnoreCase(n)))
    if !configured(t).contains(TextIndexes) then
      TextIndexes
        .declared(old.properties)
        .foreach { i =>
          val columns = i.columnIds.flatMap(kept.get)
          if columns.nonEmpty then
            warehouse.declareTextIndex(t.name, columns, i.analyzer)
          else
            warehouse.undeclareIndex(TextIndexes, t.name)
        }
    if !configured(t).contains(VectorIndexes) then
      warehouse.declareVectorIndexes(
        t.name,
        VectorIndexes.declared(old.properties).flatMap(i => kept.get(i.columnId).map(_ -> i.metric))
      )

  // Stages the table's configured indexes in the open cut, where the table declares others
  private def declareIndexes(t: MirrorTable): Unit =
    t.textIndex
      .foreach { i =>
        if i.columns.isEmpty then
          warehouse.undeclareIndex(TextIndexes, t.name)
        else
          warehouse.declareTextIndex(t.name, i.columns, i.tokenizer)
      }
    t.vectorIndexes
      .foreach(is => warehouse.declareVectorIndexes(t.name, is.map(i => i.column -> i.metric)))

  // A merge-on-read cut: a delete file of every changed key and a file of the new rows of those
  // that still exist, which reads no data file (`Mirror.morCut`)
  private def upsert(t: MirrorTable, changes: mutable.LinkedHashMap[Bytes, Option[Bytes]]): Unit =
    val keys    = changes.keys.map(t.decodeKey).toSeq
    val upserts = changes.toSeq.flatMap((pk, v) => v.map(t.decodeRow(pk, _)))
    warehouse.upsertByKey(
      t.name,
      t.schema,
      t.keySchema.names,
      Seq(ZSet.batchOf(t.keySchema, keys)),
      batches(t, upserts)
    )

  // Queues a compaction and the index builds after it on the subscriber's thread, unless they are
  // queued already. A cut that lands while they run queues the next, so at most one run is in
  // progress and one waits
  private def scheduleCompaction(): Unit = compactionLock.synchronized {
    if !closed && !compactionQueued then
      compactionQueued = true
      val executor = compactor.getOrElse {
        val e = Executors.newSingleThreadExecutor { r =>
          val t = Thread(r, s"oltp-mirror-compaction-${config.sourceId}")
          t.setDaemon(true)
          t
        }
        compactor = Some(e)
        e
      }
      executor.execute { () =>
        val run = compactionLock.synchronized {
          compactionQueued = false
          !closed
        }
        if run then
          try
            val t0 = System.nanoTime()
            val r  = compactIfDue(compactionWarehouse)
            if r.nonEmpty then
              onBackgroundCompaction(r, (System.nanoTime() - t0) / 1000000)
          catch
            case NonFatal(e) =>
              warn(s"The compaction of the mirror of ${config.sourceId} failed: ${e.getMessage}")
          // After the compaction, so that no segment is built for files it merges
          try
            buildIndexes(compactionWarehouse)
          catch
            case NonFatal(e) =>
              warn(
                s"Building the indexes of the mirror of ${config.sourceId} failed: ${e.getMessage}"
              )
      }
  }

  /**
    * Deletes the files that only versions past the mirror database's retention policy read (7 days
    * by default). Cuts and compactions never do, so an owner that keeps a mirror for long calls it
    * from time to time, on the thread of its cuts
    */
  def expire(now: Long = System.currentTimeMillis()): Expiry =
    refresh()
    warehouse.catalog.expire(now = now)

  /** Waits until the compactions and index builds scheduled before this call have finished */
  def awaitCompaction(): Unit = compactionLock
    .synchronized(compactor)
    .foreach { e =>
      try
        e.submit((() => ()): Runnable).get()
      catch
        case _: java.util.concurrent.RejectedExecutionException =>
          // Closed: close() waits for the running work
          ()
    }

  /**
    * Stops the thread of the compactions and index builds, after the running ones finish. Segments
    * that were still to be built are built after the first [[cut]] of the next subscriber
    */
  override def close(): Unit =
    val e = compactionLock.synchronized {
      closed = true
      compactor
    }
    e.foreach { e =>
      e.shutdown()
      while !e.awaitTermination(1, TimeUnit.MINUTES) do
        warn(
          s"Waiting for the compaction or index build of the mirror of ${config.sourceId} to finish"
        )
    }

  /**
    * Compacts each mirrored table whose delete files hold more than [[MirrorConfig.compactAt]] of
    * its data files' rows: every data file a delete file is dated after is rewritten without the
    * rows they hide, and the delete files retire. The compaction is its own commit, which any
    * writer may make; a failure only warns, and the next cut tries again
    */
  private[mirror] def compactIfDue(w: LogWarehouse = warehouse): Seq[TableRewrite] = config
    .compactAt
    .toSeq
    .flatMap { at =>
      val view = w.catalog.latest
      config
        .tables
        .flatMap { t =>
          view
            .tableNamed(t.name)
            .flatMap { (id, _) =>
              val deleted = view.deleteFiles(id).map(_._2.file.rows).sum
              Option
                .when(deleted > 0 && deleted > at * view.files(id).map(_._2.file.rows).sum) {
                  try
                    Some(
                      w.rewriteFiles(t.name, RewriteOptions().withDeleteCoverage(0.0), optimizer)
                    )
                  catch
                    case NonFatal(e) =>
                      warn(s"The compaction of mirrored table ${t.name} failed: ${e.getMessage}")
                      None
                }
                .flatten
            }
        }
    }

  private[mirror] def optimizer: OptimizerOptions = OptimizerOptions.fromSystem()

  // The mirrored tables that declare an index whose segments are built after cuts
  private def indexedTables(w: LogWarehouse): Seq[MirrorTable] =
    val view  = w.catalog.latest
    val kinds = TableIndex.all.filter(k => optimizer.isEnabled(k.buildToggle))
    config
      .tables
      .filter(t =>
        view
          .tableNamed(t.name)
          .exists((_, row) => kinds.exists(_.declared(row.properties).nonEmpty))
      )

  /**
    * Builds the index segments that the mirrored tables' files lack. A failure only warns: a file
    * without a segment is scanned
    */
  private[mirror] def buildIndexes(w: LogWarehouse = warehouse): Unit = indexedTables(w).foreach(
    t => w.buildIndexesOfNewFiles(t.name, optimizer)
  )

  // A copy-on-write keyed rewrite: the files that hold a changed key are rewritten without the
  // key's old row, and the changed keys that still exist are added
  private def rewrite(t: MirrorTable, changes: mutable.LinkedHashMap[Bytes, Option[Bytes]]): Unit =
    val keys    = changes.keysIterator.map(t.decodeKey).toIndexedSeq
    val changed = keys.iterator.map(ZSet.keyOf).toSet
    val upserts = changes.iterator.flatMap((pk, v) => v.map(t.decodeRow(pk, _))).toIndexedSeq
    val filter  = t
      .keySchema
      .fields
      .indices
      .flatMap { i =>
        val f = t.keySchema(i)
        ScanFilters.valuesFilter(f.name, f.ptype, keys.map(_(i)))
      }
      .reduceOption(_ && _)
    val (parts, close) = warehouse.parts(t.name, t.schema, filter)
    try
      val touched = parts.flatMap { part =>
        val rows = ZSet.rowsOf(part.scan(ScanSpec()).toSeq).toIndexedSeq
        val kept = rows.filterNot(r => changed.contains(ZSet.keyOf(t.keyIndexes.map(r))))
        Option.when(kept.size < rows.size)(part.filePath -> kept)
      }
      if touched.nonEmpty then
        warehouse.replaceFiles(
          t.name,
          t.schema,
          touched.map(_._1),
          batches(t, touched.flatMap(_._2) ++ upserts),
          filter
        )
      else if upserts.nonEmpty then
        warehouse.append(t.name, t.schema, batches(t, upserts))
    finally
      close()

  end rewrite

  private def batches(t: MirrorTable, rows: Seq[ZSet.Row]): Seq[Batch] =
    if rows.isEmpty then
      Nil
    else
      Seq(ZSet.batchOf(t.schema, rows))

end MirrorSubscriber

object MirrorSubscriber:
  /** What the names of the mirrors' pins start with */
  val PinPrefix: String = "mirror:"

  /** The pin of the mirror of source `sourceId` */
  def pinOf(sourceId: String): String = s"${PinPrefix}${sourceId}"

  // The rows that one batch of a seed holds
  private[mirror] val SeedBatchRows = 65536

  /** The rows of `t` in `tx`, read as the batches are, so that a large table never is in memory */
  private class SeedBatches(tx: Transaction, t: MirrorTable)
      extends scala.collection.immutable.AbstractSeq[Batch]:
    override def iterator: Iterator[Batch] =
      val until = Bytes.prefixEnd(t.prefix)
      Iterator.unfold(Option(t.prefix)) {
        _.flatMap { from =>
          val rows = tx.scan(from, until, SeedBatchRows)
          Option.when(rows.nonEmpty) {
            val batch = ZSet.batchOf(t.schema, rows.map((k, v) => t.decodeRow(t.primaryKey(k), v)))
            // The next key after the last one read
            val next =
              Option.when(rows.size == SeedBatchRows)(rows.last._1 ++ Bytes(Array[Byte](0)))
            (batch, next)
          }
        }
      }

    override def length: Int          = iterator.size
    override def apply(i: Int): Batch = iterator.drop(i).next()

  end SeedBatches

  // The version of a mirrored table, and the store's history mark at it
  private case class Held(table: LogId, version: Long, mark: Long)

end MirrorSubscriber
