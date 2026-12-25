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

import wvlet.lang.lstore.LogBranch
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogRootCodec
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.IndexFiles
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * The outcome of a garbage collection pass: orphan files and their bytes deleted, stale staged
  * changesets discarded, and dropped branches whose logs and roots were removed
  */
case class Orphans(
    files: Int = 0,
    bytes: Long = 0L,
    staging: Int = 0,
    branches: Int = 0,
    workspaces: Option[WorkspaceGc.Result] = None
):
  private[lstore] def fields: Seq[(String, JSONLong)] =
    Seq(
      "orphan_files" -> JSONLong(files),
      "orphan_bytes" -> JSONLong(bytes),
      "staging"      -> JSONLong(staging),
      "branches"     -> JSONLong(branches)
    ) ++
      workspaces
        .toSeq
        .flatMap(w =>
          Seq("objects_marked" -> JSONLong(w.marked), "objects_swept" -> JSONLong(w.swept))
        )

  /** `{"orphan_files": 3, ...}`, the content of `call remove_orphans()` */
  def toJSON: String = JSONObject(fields).toJSON

/**
  * Garbage collection of a database: deletes the files under `data/`, `partition_sets/`,
  * `indexes/`, `segments/`, `staging/`, `merges/`, `roots/`, `retention/`, `subscriptions/`, and
  * Iceberg export folders that nothing names, and the logs and roots of dropped branches, once they
  * are older than the grace period by their storage modification time.
  *
  * Named: every file and partition set the log of a live branch references at any version (expiry
  * deletes those), the data files an Iceberg export names, the files of a staged changeset still
  * open, each retained root and its partition sets, the latest retention record, and in an export
  * folder its `export.json`, hint, and the metadata of the versions they name
  * ([[IcebergExport.unnamed]]). The grace period protects writes in progress: a write puts its
  * files before the commit or the staged changeset that names them.
  */
object CatalogOrphans extends LogSupport:
  /** Longer than any write or transaction block */
  val DefaultGraceMillis: Long = LogStorage.GraceMillis

  // Marks a dropped branch's folder; the folder goes once the mark is older than the grace period
  private val droppedMark = "dropped"

  // Files are looked for this long before the last check's cutoff again
  private val marginMillis = 24L * 3600 * 1000

  /** Removes the garbage of the database of `c` older than `graceMillis` at time `now` */
  def remove(
      c: LogCatalog,
      now: Long = System.currentTimeMillis(),
      graceMillis: Long = DefaultGraceMillis
  ): Orphans =
    val sets = PassPartitionSets(c.relations.setSource)
    removeSince(c, now, graceMillis, sets, None)._1

  /**
    * [[remove]], where data files the pass of record `last` checked are left out, unless a branch
    * or an export is gone since. `pass` holds the partition sets read so far. Returns also what
    * this call checked
    */
  private[lstore] def removeSince(
      c: LogCatalog,
      now: Long,
      graceMillis: Long,
      pass: PassPartitionSets,
      last: Option[PassRecord]
  ): (Orphans, PassRecord) =
    val storage = c.database
    val cutoff  = now - graceMillis
    // Sizes and times come with the listings: one request per folder on an object store
    val listed = collection.mutable.HashMap.empty[String, Option[LogFileInfo]]
    def old(path: String): Option[Long] = listed
      .getOrElse(path, storage.info(path))
      .collect {
        case i if i.modifiedMillis < cutoff =>
          i.size
      }

    // Before the data files: a file with an index was there, so if it isn't listed below, it was
    // deleted, and no file gets its name again (`IndexSegments.lean`, `collect_gone`)
    val (footerIndexes, segments) = storage
      .listInfo(IndexFiles.Folder)
      .toList
      .partition((p, _) => FooterIndex.attemptOfIndex(p).isDefined)
    // The data files left of each transaction and table with a footer index. The same order of
    // listings holds for them: the index is put after all of its files
    val footerFiles =
      footerIndexes
        .flatMap((p, _) => FooterIndex.attemptOfIndex(p))
        .map(_ -> java.util.concurrent.atomic.AtomicLong())
        .toMap
    def filesWithFooter(p: String) = FooterIndex.attemptOf(p).flatMap(footerFiles.get)
    val indexFiles                 = segments.flatMap((p, info) =>
      IndexFiles.parse(p).map((data, suffix) => IndexFile(p, info, data, suffix))
    )
    val indexed      = indexFiles.map(_.dataPath).toSet
    val stillIndexed = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()

    // The data files to look at after the pass of record `r`. A database has far more data files than
    // other files, so the listing keeps only these: not those within the grace period, which stay
    // anyway
    def dataFiles(r: Option[PassRecord]): Seq[(String, Option[LogFileInfo])] =
      footerFiles.values.foreach(_.set(0))
      storage.listInfoWhere("data/") { (p, info) =>
        filesWithFooter(p).foreach(_.incrementAndGet())
        if indexed.contains(p) then
          stillIndexed.add(p)
        info.exists { i =>
          i.modifiedMillis < cutoff &&
          r.forall(r => i.modifiedMillis >= r.cutoffMillis - marginMillis || r.held.contains(p))
        }
      }

    // List the candidates before reading what names them, so a file written in between is never
    // one; the grace period covers files written before the listing and named after it
    val folders = IndexedSeq(
      "staging/",
      "data/",
      "partition_sets/",
      "segments/",
      "branches/",
      "roots/",
      WorkspaceGc.Folder
    )
    val found =
      LogCatalog.parallelCalls(folders.size) { i =>
        if folders(i) == "data/" then
          dataFiles(last)
        else
          storage.listInfo(folders(i)).toList
      }
    folders.zip(found).filterNot(_._1 == "data/").foreach(listed ++= _._2)
    val paths       = folders.zip(found.map(_.map(_._1))).toMap
    val staged      = paths("staging/")
    val branchFiles = paths("branches/")
    val rootFiles   = paths("roots/")
    val workspaces  = paths(WorkspaceGc.Folder).nonEmpty

    // Stale staged changesets first: their files become candidates below
    val (stale, open_) = staged.partition(p => old(p).isDefined)
    storage.deleteAll(stale)
    val openTx = open_.map(_.stripPrefix("staging/")).toSet

    // Roots by seq: `roots/latest` is a hint, which every root write replaces
    val mainRoots = rootFiles.filter(LogStorage.rootSeqOf(_).isDefined)

    // Branches from the same listing as their files: `branch.json` is put before a branch's files
    val (branches, records) = CatalogExpiry.both(
      LogBranches.listed(storage, branchFiles, LogCatalog.parallelCalls),
      storage
        .listInfo(RetentionRecord.folder)
        .filter((p, _) => RetentionRecord.numberOf(p).isDefined)
        .toIndexedSeq
    )
    val live  = CatalogExpiry.branchesOf(c, branches)
    val named = collection.mutable.Set.empty[String]
    live.foreach(b => named ++= b.relations.partitionSets.entries.flatMap(_._2.map(_.row.set.path)))
    // Files of Iceberg exports, which a truncated log may no longer reference, and the files of
    // export folders that no export names
    val (exported, exportFiles, exports) = IcebergExport.unnamed(
      storage,
      live.map(IcebergExport.scopeOf)
    )
    named ++= exported
    // The roots this process adopted, which its reads use
    live.flatMap(_.root).foreach(r => named ++= setsOf(r))

    val record   = RetentionRecord.latestOf(storage, records.map(_._1))._2
    val allRoots = mainRoots ++ ownRoots(branchFiles, branches)
    val roots    = allRoots.toSet -- keptRoots(live, branches, record, rootFiles, branchFiles, old)
    // Root partition sets of every root that stays; None when one can't be read
    val rootSets =
      allRoots
        .filterNot(roots.contains)
        .foldLeft(Option(Set.empty[String])) { (acc, path) =>
          acc.flatMap { s =>
            try
              storage.read(path).map(b => s ++ setsOf(CatalogRoots.decode(b))).orElse(Some(s))
            catch
              case NonFatal(e) =>
                warn(s"Keeping every root partition set: ${path} can't be read: ${e.getMessage}")
                None
          }
        }
    def isRootFile(path: String): Boolean =
      path.startsWith("partition_sets/") || path.startsWith("segments/")
    val branchIds = live.map(_.branchId).toSet
    val since     = last.filter(r => r.branches.subsetOf(branchIds) && r.exports.subsetOf(exports))
    // Data files to look up in the partition sets, which few passes have. A listing made here for
    // want of `since` has no file that the first one lacked: files past the grace period are older
    // than either
    val data =
      if since == last then
        found(folders.indexOf("data/"))
      else
        dataFiles(None)
    listed ++= data
    val unknown = data
      .map(_._1)
      .filter(p => !named.contains(p) && !isStaged(p, openTx) && old(p).isDefined)
    named ++= namedAmong(unknown, live, pass, since.map(_ => p => listed(p).map(_.modifiedMillis)))
    val candidates = data.map(_._1) ++ paths("partition_sets/") ++ paths("segments/")
    def isNamed(path: String): Boolean =
      named.contains(path) || isStaged(path, openTx) ||
        (isRootFile(path) && rootSets.forall(_.contains(path)))

    // Data files before roots and the files of roots, so an interrupted pass leaves no unlisted
    // file
    val orphans = candidates
      .filterNot(isNamed)
      .flatMap(p => old(p).map(p -> _))
      .sortBy((p, _) => (isRootFile(p), p))
    val (setFiles, files) = orphans.partition((p, _) => isRootFile(p))
    storage.deleteAll(files.map(_._1))
    // Indexes after their data files, and those that no table declares any more
    files.foreach { (p, _) =>
      stillIndexed.remove(p)
      filesWithFooter(p).foreach(_.decrementAndGet())
    }
    // For each kind, None while a table declares an index that this build doesn't know: any segment
    // of the kind may be of it
    lazy val declared: Seq[(TableIndex, Option[Set[String]])] =
      val properties = live.flatMap(tableProperties)
      TableIndex
        .all
        .map(k =>
          k ->
            Option.when(!properties.exists(k.isUnknown))(
              properties.flatMap(k.declared).map(_.suffix).toSet
            )
        )
    val segmentOrphans = indexFiles
      .filter(f =>
        !stillIndexed.contains(f.dataPath) ||
          f.info.exists(_.modifiedMillis < cutoff) &&
          declared.exists((k, suffixes) =>
            k.isKnown(f.suffix) && suffixes.exists(!_.contains(f.suffix))
          )
      )
      .map(f => f.path -> f.info.fold(0L)(_.size))
    val indexOrphans =
      segmentOrphans ++
        footerIndexes.collect {
          case (p, info) if FooterIndex.attemptOfIndex(p).exists(footerFiles(_).get == 0) =>
            p -> info.fold(0L)(_.size)
        }
    storage.deleteAll(indexOrphans.map(_._1))
    val exportOrphans = IcebergExport.sweep(storage, exportFiles, cutoff)
    val rootFiles_    = roots.toSeq.sorted.flatMap(p => old(p).map(p -> _))
    storage.deleteAll(rootFiles_.map(_._1))
    storage.deleteAll(setFiles.map(_._1))

    val staleRecords_ = staleRecords(records, cutoff)
    // One at a time from the oldest, so every record left has all the later ones: a reader that
    // starts from `retention/latest` reads on from the record it names until one is missing
    staleRecords_.map(_._1).sorted.foreach(p => storage.deleteAll(Seq(p)))
    // A dropped branch's commits stay a reuse source for half the grace period, so its folder,
    // which holds sweeps back, stays a whole one
    val workspaceCutoff         = now - graceMillis.max(LogStorage.GraceMillis)
    val (dropped, droppedBytes) = removeDropped(
      storage,
      branchFiles,
      branches,
      listed,
      if workspaces then
        workspaceCutoff
      else
        cutoff
    )

    val objects =
      Option.when(workspaces)(
        WorkspaceGc.collect(
          storage,
          live,
          record,
          paths(WorkspaceGc.Folder),
          isStagedObject(_, openTx),
          p => listed.get(p).flatten.map(_.size).getOrElse(0L),
          now,
          workspaceCutoff,
          droppedFolders(branchFiles, branches).nonEmpty
        )
      )

    val subscriptions = LogSubscriptions.collect(
      storage,
      live.map(b => LogSubscriptions.folderOf(b.branchId)).toSet,
      cutoff
    )
    // Records pin objects for a whole grace period, whatever shorter one this pass uses
    val merges  = StagedMerges.collect(storage, workspaceCutoff)
    val checked = PassRecord(cutoff, now, branchIds, exports)
    val deleted =
      files ++ indexOrphans ++ exportOrphans ++ rootFiles_ ++ setFiles ++ staleRecords_ ++
        subscriptions ++ merges
    val orphans_ = Orphans(
      deleted.size + dropped._2,
      deleted.map(_._2).sum + droppedBytes,
      stale.size,
      dropped._1,
      objects
    )
    (orphans_, checked)

  end removeSince

  private case class IndexFile(
      path: String,
      info: Option[LogFileInfo],
      dataPath: String,
      suffix: String
  )

  // The properties of a branch's tables, also of dropped ones, which may be restored
  private def tableProperties(b: LogCatalog): Iterator[Map[String, String]] = b
    .relations
    .tables
    .entries
    .iterator
    .flatMap(_._2.lastOption)
    .map(_.row.properties)

  // Which of the data files `files` the log of a branch in `live` references. With their times
  // (`timeOf`), first looks in the partition sets with files committed since the oldest of them,
  // where a live file is; only a file found in none of those needs every set
  private def namedAmong(
      files: Seq[String],
      live: Seq[LogCatalog],
      pass: PassPartitionSets,
      timeOf: Option[String => Option[Long]]
  ): Set[String] =
    def among(paths: Seq[String], skipped: LogCatalog => Set[String]): Set[String] =
      if paths.isEmpty then
        Set.empty
      else
        val wanted = paths.toSet
        live
          .flatMap(b =>
            CatalogExpiry
              .referenced(b, Long.MaxValue, pass, skipped(b))
              .keysIterator
              .filter(wanted.contains)
          )
          .toSet
    val recent =
      timeOf match
        case Some(f) if files.nonEmpty =>
          val from = files.flatMap(p => f(p)).minOption.getOrElse(0L) - 3600 * 1000
          among(files, setsBefore(_, from))
        case _ =>
          Set.empty[String]
    recent ++ among(files.filterNot(recent.contains), _ => Set.empty)

  // The partition sets of branch `b` whose files were all committed before time `from`
  private def setsBefore(b: LogCatalog, from: Long): Set[String] =
    val head  = b.head
    val first = CatalogExpiry
      .timesOf(b, head)
      .collectFirst {
        case (seq, t) if t >= from =>
          seq
      }
      .getOrElse(head + 1)
    val own = b
      .relations
      .partitionSets
      .entries
      .flatMap(_._2.filter(_.addedSeq < first).map(_.row.set.path))
    val inRoot = b
      .relations
      .root
      .toSeq
      .flatMap(_.sets)
      .filter(_.index.exists(_.last.seq < first))
      .map(_.set.path)
    own.toSet ++ inRoot

  // The partition sets and segments a root names
  private def setsOf(r: CatalogRoot): Set[String] = r.partitionSetPaths ++ r.segments.map(_.path)

  // A workspace object an open transaction uploaded: `workspaces/.../<tx_id>-<k>`
  private def isStagedObject(path: String, openTx: Set[String]): Boolean = openTx.contains(
    path.substring(path.lastIndexOf('/') + 1).takeWhile(_ != '-')
  )

  // A file a staged changeset still open wrote: `<tx_id>-<n>.parquet` in a table's folder, or any
  // file in the folder `<tx_id>.<op>` of a table it creates
  private def isStaged(path: String, openTx: Set[String]): Boolean =
    path.split('/') match
      case Array(_, folder, name) =>
        openTx.contains(name.takeWhile(_ != '-')) || openTx.contains(folder.takeWhile(_ != '.'))
      case _ =>
        false

  // The roots of live branches in their own folders
  private def ownRoots(branchFiles: Seq[String], branches: Seq[LogBranch]): Seq[String] = branches
    .flatMap { b =>
      val folder = LogBranches.folder(b.name, b.id)
      branchFiles.filter(p =>
        p.startsWith(folder + "roots/") && LogStorage.rootSeqOf(p.stripPrefix(folder)).isDefined
      )
    }

  /**
    * The roots that stay: of each live branch, its latest root, every root at or above its floor or
    * its log's horizon, and every root from the newest one older than the grace period on. A
    * process that opened before a root was written still reads an older one, so that one stays for
    * the grace period. A branch's roots include its parent's up to its fork, so the parent's root a
    * branch opens from stays too. After truncation only a root at or above the horizon can be
    * opened, and the horizon is at most every floor, so the newest such root always stays
    */
  private def keptRoots(
      live: Seq[LogCatalog],
      branches: Seq[LogBranch],
      record: RetentionRecord,
      rootFiles: Seq[String],
      branchFiles: Seq[String],
      old: String => Option[Long]
  ): Set[String] =
    val byName = branches.map(b => b.name -> b).toMap
    // Where root `seq` of branch `name` is stored: a branch's roots up to its fork are its parent's
    def location(name: String, seq: Long): Option[String] =
      if name == LogBranches.Main then
        Some(LogStorage.rootPath(seq))
      else
        byName
          .get(name)
          .flatMap { b =>
            if seq <= b.forkSeq then
              location(b.parent, seq)
            else
              Some(LogBranches.folder(b.name, b.id) + LogStorage.rootPath(seq))
          }
    // The seqs of the roots of branch `name` from the latest, from the listings of `roots/` and
    // `branches/`, as a listing of the branch's `roots/` gives them
    def seqs(name: String, depth: Int): Seq[Long] =
      if name == LogBranches.Main then
        LogRootCodec.seqsOf(rootFiles)
      else
        byName
          .get(name)
          .filter(_ => depth <= branches.size)
          .fold(Seq.empty[Long]) { b =>
            val folder = LogBranches.folder(b.name, b.id)
            val own    = LogRootCodec.seqsOf(
              branchFiles.filter(_.startsWith(folder + "roots/")).map(_.stripPrefix(folder))
            )
            (own.filter(_ > b.forkSeq) ++ seqs(b.parent, depth + 1).filter(_ <= b.forkSeq))
              .sorted
              .reverse
          }
    live
      .flatMap { b =>
        val seqs_   = seqs(b.branch, 0)
        val f       = record.floorOf(b.branchId).floor
        val h       = b.latest.horizon
        val settled = seqs_.find(s => location(b.branch, s).flatMap(old).isDefined)
        seqs_
          .filter(s => s == seqs_.head || s >= f || (h > 0 && s >= h) || settled.forall(s >= _))
          .flatMap(s => location(b.branch, s))
      }
      .toSet

  end keptRoots

  // Retention records but the latest, each once the record after it is older than the grace
  // period: a writer that read it as the latest would have written the next one by then
  private def staleRecords(
      records: IndexedSeq[(String, Option[LogFileInfo])],
      cutoff: Long
  ): Seq[(String, Long)] = records
    .zip(records.drop(1))
    .flatMap { case ((p, info), (_, next)) =>
      next.filter(_.modifiedMillis < cutoff).flatMap(_ => info.map(i => p -> i.size))
    }

  /**
    * Marks the folder of each dropped branch, and removes those marked before the grace period.
    * Returns the branches removed with their file count, and their bytes
    */
  // The files of each branch folder no live branch has: dropped branches not yet removed
  private def droppedFolders(
      branchFiles: Seq[String],
      branches: Seq[LogBranch]
  ): Map[String, Seq[String]] =
    val live = branches.map(b => LogBranches.folder(b.name, b.id)).toSet
    branchFiles
      .flatMap { p =>
        p.split('/') match
          case parts if parts.length >= 4 =>
            Some(s"${parts(0)}/${parts(1)}/${parts(2)}/" -> p)
          case _ =>
            None
      }
      .groupMap(_._1)(_._2)
      .filterNot((f, _) => live.contains(f))

  private def removeDropped(
      storage: LogStorage,
      branchFiles: Seq[String],
      branches: Seq[LogBranch],
      listed: collection.Map[String, Option[LogFileInfo]],
      cutoff: Long
  ): ((Int, Int), Long) =
    val folders = droppedFolders(branchFiles, branches)
    var removed = 0
    var files   = 0
    var bytes   = 0L
    folders
      .toSeq
      .sortBy(_._1)
      .foreach { (folder, paths) =>
        val mark = folder + droppedMark
        listed.getOrElse(mark, storage.info(mark)) match
          case None =>
            storage.putIfAbsent(mark, Array.emptyByteArray)
          case Some(i) if i.modifiedMillis < cutoff =>
            // A re-created branch has a new id, so a dropped folder never becomes live again
            val content = paths.filterNot(_ == mark)
            content.foreach(p => listed.getOrElse(p, storage.info(p)).foreach(i => bytes += i.size))
            storage.deleteAll(content)
            storage.delete(mark)
            removed += 1
            files += content.size
          case _ =>
            ()
      }
    ((removed, files), bytes)

  end removeDropped

end CatalogOrphans
