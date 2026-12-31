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
import wvlet.lang.engine.catalog.lstore.CatalogOp.AddFiles
import wvlet.lang.engine.catalog.lstore.CatalogOp.AttachPartitionSet
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogBranch
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogRootCodec
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTruncationMarks
import wvlet.lang.lstore.index.IndexFiles
import wvlet.uni.json.JSON

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * A problem `check` found: `kind` is `log`, `data_file`, `partition_set`, `root`, `index`, or
  * `state`, and `path` the file it is about
  */
case class CheckIssue(kind: String, path: String, detail: String)

/** A branch as `check` found it: its latest version, state hash there, and the roots it checked */
case class BranchCheck(branch: String, version: Long, stateHash: Option[String], roots: Seq[Long])

/** The outcome of [[LogCatalogCheck.run]] */
case class CatalogCheck(
    branches: Seq[BranchCheck],
    logRecords: Int,
    dataFiles: Int,
    partitionSets: Int,
    issues: Seq[CheckIssue]
):
  def ok: Boolean = issues.isEmpty

  /** The content of `call check()` */
  def toJSON: String =
    import JSON.*
    JSONObject(
      Seq(
        "ok"             -> JSONBoolean(ok),
        "log_records"    -> JSONLong(logRecords),
        "data_files"     -> JSONLong(dataFiles),
        "partition_sets" -> JSONLong(partitionSets),
        "branches"       ->
          JSONArray(
            branches
              .map(b =>
                JSONObject(
                  Seq(
                    "branch"     -> JSONString(b.branch),
                    "version"    -> JSONLong(b.version),
                    "state_hash" -> b.stateHash.map(JSONString(_)).getOrElse(JSONNull()),
                    "roots"      -> JSONArray(b.roots.map(JSONLong(_)).toIndexedSeq)
                  )
                )
              )
              .toIndexedSeq
          ),
        "issues" ->
          JSONArray(
            issues
              .map(i =>
                JSONObject(
                  Seq(
                    "kind"   -> JSONString(i.kind),
                    "path"   -> JSONString(i.path),
                    "detail" -> JSONString(i.detail)
                  )
                )
              )
              .toIndexedSeq
          )
      )
    ).toJSON

  end toJSON

  /** The text report of `wvlet catalog check` */
  def report(path: String): String =
    val b = StringBuilder()
    b ++= s"Checked ${path}: log records ${logRecords}, data files ${dataFiles}, " +
      s"partition sets ${partitionSets}, roots ${branches.map(_.roots.size).sum}\n"
    branches.foreach { br =>
      b ++=
        s"  branch ${br.branch}: version ${br.version}, state hash ${br.stateHash.getOrElse("-")}"
      if br.roots.nonEmpty then
        b ++= s", roots at ${br.roots.mkString(", ")}"
      b ++= "\n"
    }
    if ok then
      b ++= "OK\n"
    else
      b ++=
        s"${issues.size} issue${
            if issues.size == 1 then
              ""
            else
              "s"
          }:\n"
      issues.foreach(i => b ++= s"  ${i.kind} ${i.path}: ${i.detail}\n")
    b.result()

end CatalogCheck

/**
  * Checks an L-Store database (`wvlet catalog check`, `call check()`), reading only: on every
  * branch, the log's checksums and that its seqs are dense from 1; that every data file and
  * partition set a log record names exists with the size and checksum of its entry; that each root
  * is adopted and gives the reads of full replay at its seq, unless expiry deleted what they need,
  * and the state hash it recorded; and the state hash at the latest version ([[CatalogStateHash]]).
  * A missing file or partition set that no retained version reads was deleted by expiry and is not
  * an issue
  */
object LogCatalogCheck:
  // The data files that log records and partition sets name
  private class SeenFiles:
    // The last entry of each path
    val byPath = mutable.LinkedHashMap.empty[String, DataFile]
    // A file outside the database may be replaced and added again, with another entry
    private val external = mutable.LinkedHashMap.empty[(String, Long, Option[Long]), DataFile]

    def add(f: DataFile): Unit =
      byPath(f.path) = f
      if f.isExternal then
        external(entryOf(f)) = f

    def all: Iterator[DataFile] = byPath.valuesIterator.filterNot(_.isExternal) ++ external.values

  private def entryOf(f: DataFile) = (f.path, f.bytes, f.checksum)

  // What no retained version of any branch reads, so that expiry may have deleted it
  private trait Expired:
    def path(p: String): Boolean
    def file(f: DataFile): Boolean

  private def always(expired: Boolean): Expired =
    new Expired:
      def path(p: String)   = expired
      def file(f: DataFile) = expired

  /** `location` is the database's folder, by which files outside it are read */
  def run(database: LogStorage, location: String = ""): CatalogCheck =
    val issues  = Seq.newBuilder[CheckIssue]
    val files   = SeenFiles()
    val sets    = mutable.LinkedHashMap.empty[String, (PartitionSet, Int)]
    val records = mutable.HashSet.empty[String]
    val infos   = LogBranches
      .names(database)
      .flatMap { name =>
        try
          val info = LogBranches.read(database, name)
          LogBranches.storage(database, name)
          info
        catch
          case NonFatal(e) =>
            issues += CheckIssue("state", s"branch ${name}", s"can't be opened: ${e.getMessage}")
            None
      }
    val branchesById                     = infos.map(b => b.id -> b).toMap
    def isDropped(b: LogBranch): Boolean = !LogBranches.read(database, b.name).exists(_.id == b.id)
    val (checked, replays)               = (None +: infos.map(Some(_)))
      .flatMap { info =>
        val name  = info.fold(LogBranches.Main)(_.name)
        val found = Seq.newBuilder[CheckIssue]
        try
          val storage = LogBranches.storage(database, name)
          val first   = checkLog(database, storage, name, found, files, sets, records)
          val result = checkBranch(database, storage, name, branchesById, first, found, files, sets)
          val branchIssues = found.result()
          // A branch dropped since the listing has nothing to check
          Option.unless(branchIssues.nonEmpty && info.exists(isDropped)) {
            issues ++= branchIssues
            result
          }
        catch
          case NonFatal(_) if info.exists(isDropped) =>
            None
      }
      .unzip
    // Each with whether expiry explains it
    val found = Seq.newBuilder[(CheckIssue, Expired => Boolean)]
    sets
      .values
      .foreach { (s, version) =>
        database.read(s.path) match
          case None =>
            found += CheckIssue("partition_set", s.path, "is missing") -> (_.path(s.path))
          case Some(bytes) if PartitionSets.checksum(bytes) != s.checksum =>
            found +=
              CheckIssue(
                "partition_set",
                s.path,
                "fails the checksum of its pointer: it was truncated or replaced"
              ) -> (_ => false)
          case Some(bytes) =>
            try
              PartitionSets.decode(bytes, version).foreach((_, p) => files.add(p.file))
            catch
              case NonFatal(e) =>
                found += CheckIssue("partition_set", s.path, s"can't be read: ${e.getMessage}") ->
                  (_ => false)
      }
    files
      .all
      .foreach(f =>
        checkDataFile(database, f, location).foreach(i =>
          found += i -> (x => (f.isExternal || i.detail == "is missing") && x.file(f))
        )
      )
    // Read after the files, since an expiry pass records its floors before it deletes files
    val retention =
      try
        Some(RetentionRecord.latest(database))
      catch
        case NonFatal(e) =>
          issues +=
            CheckIssue(
              "state",
              RetentionRecord.folder,
              s"its latest record can't be read, so missing files aren't reported: ${e.getMessage}"
            )
          None
    val results = found.result()
    if results.nonEmpty then
      val expired = retention.fold(always(true))(expiredBy(database, _, replays, branchesById))
      issues ++= results.filterNot((_, isExplained) => isExplained(expired)).map(_._1).distinct
    checkWorkspaces(database, retention.map(_._2), replays, branchesById, issues)
    checkIndexes(database, files.byPath, issues)
    CatalogCheck(checked, records.size, files.byPath.size, sets.size, issues.result())

  end run

  // The floor of branch `c`: one without a recorded floor has its parent's
  private def floorOf(
      c: LogCatalog,
      retention: RetentionRecord,
      branchesById: Map[String, LogBranch]
  ): BranchFloor =
    c.branchInfo.fold(retention.floorOf(c.branchId))(retention.floorOf(_, branchesById))

  // Every index segment reads as it was written, and has the rows of its data file. A missing one is
  // no issue, nor is one of an unknown kind or another version
  private def checkIndexes(
      database: LogStorage,
      files: collection.Map[String, DataFile],
      issues: mutable.Builder[CheckIssue, Seq[CheckIssue]]
  ): Unit =
    val (footers, segments) = listAll(database, IndexFiles.Folder).partition(p =>
      FooterIndex.attemptOfIndex(p).isDefined
    )
    checkFooterIndexes(database, files, footers.toSeq, issues)
    segments.foreach(checkSegment(database, files, _, issues))

  // Every footer index reads as it was written, and has the size and the rows of each data file
  private def checkFooterIndexes(
      database: LogStorage,
      files: collection.Map[String, DataFile],
      paths: Seq[String],
      issues: mutable.Builder[CheckIssue, Seq[CheckIssue]]
  ): Unit =
    lazy val filesOf = files.values.groupBy(f => FooterIndex.pathOf(f.path))
    // Those of other versions have other names
    paths
      .filter(p => FooterIndex.attemptOfIndex(p).exists(a => p == FooterIndex.pathOfAttempt(a)))
      .foreach { path =>
        def issue(detail: String) =
          issues +=
            CheckIssue("index", path, s"${detail}. Delete it: queries then read the files' footers")
        try
          FooterIndex
            .read(database, path)
            .foreach { index =>
              index.load(s => s.columns.indices)
              val sizes = index.files.toMap
              filesOf
                .getOrElse(Some(path), Nil)
                .foreach { f =>
                  sizes
                    .get(f.path)
                    .foreach { size =>
                      if size != f.bytes then
                        issue(s"has ${size} bytes for ${f.path}, but its entry has ${f.bytes}")
                      else
                        index
                          .footer(f.path, size)
                          .filter(_.numRows != f.rows)
                          .foreach(m =>
                            issue(
                              s"has ${m.numRows} rows for ${f.path}, but its entry has ${f.rows}"
                            )
                          )
                    }
                }
            }
        catch
          case NonFatal(e) =>
            issue(s"can't be read: ${e.getMessage}")
      }

  end checkFooterIndexes

  private def checkSegment(
      database: LogStorage,
      files: collection.Map[String, DataFile],
      path: String,
      issues: mutable.Builder[CheckIssue, Seq[CheckIssue]]
  ): Unit =
    for
      (data, suffix) <- IndexFiles.parse(path)
      kind           <- TableIndex.all.find(_.isCurrent(suffix))
    do
      def issue(detail: String) =
        issues +=
          CheckIssue(
            "index",
            path,
            s"${detail}. Rebuild it with build_${kind.kind}_index(rebuild: true)"
          )
      try
        kind
          .verify(database, path)
          .foreach { s =>
            if s.suffix != suffix then
              issue("has other settings than its name")
            files
              .get(data)
              .filter(_.rows != s.rows)
              .foreach(f => issue(s"has ${s.rows} rows, but its data file has ${f.rows}"))
          }
      catch
        case NonFatal(e) =>
          issue(s"can't be read: ${e.getMessage}")

  // Every workspace object a retained version of any branch names exists, and each entry's bytes
  // in it match the entry's size, CRC32, and SHA-256; every workspace mark can be read
  private def checkWorkspaces(
      database: LogStorage,
      retention: Option[RetentionRecord],
      replays: Seq[Option[LogCatalog]],
      branchesById: Map[String, LogBranch],
      issues: mutable.Builder[CheckIssue, Seq[CheckIssue]]
  ): Unit =
    val entries = mutable.LinkedHashMap.empty[String, mutable.Set[WorkspaceEntry]]
    replays
      .flatten
      .foreach { c =>
        try
          val floor = retention.fold(BranchFloor())(floorOf(c, _, branchesById))
          val kept  = WorkspaceGc.kept(c, floor, c.head)
          c.relations
            .workspaceFiles
            .entries
            .foreach((_, vs) =>
              vs.map(_.row)
                .filter(e => kept.contains(e.objectPath))
                .foreach(e => entries.getOrElseUpdate(e.objectPath, mutable.Set.empty) += e)
            )
        catch
          // A branch that can't be replayed is reported by checkBranch
          case NonFatal(_) =>
      }
    entries.foreach { (path, es) =>
      def issue(detail: String) = issues += CheckIssue("workspace_object", path, detail)
      try
        database.read(path) match
          case None =>
            if retention.isDefined then
              issue("is missing")
          case Some(bytes) =>
            es.toSeq
              .sortBy(_.offset)
              .foreach { e =>
                val off = e.offset.getOrElse(0L)
                if off + e.bytes > bytes.length then
                  issue(s"is ${bytes.length} bytes, but an entry reads ${e.bytes} at ${off}")
                else
                  val slice = bytes.slice(off.toInt, (off + e.bytes).toInt)
                  if PartitionSets.checksum(slice) != e.crc32 || Encoding.sha256(slice) != e.sha256
                  then
                    issue(s"fails the checksum of the entry at offset ${off}")
              }
      catch
        case NonFatal(e) =>
          issue(s"can't be read: ${e.getMessage}")
    }
    listAll(database, WorkspaceGc.MarkFolder).foreach { p =>
      try
        database.read(p).foreach(WorkspaceMark.decode)
      catch
        case NonFatal(e) =>
          issues += CheckIssue("workspace_mark", p, s"can't be read: ${e.getMessage}")
    }

  end checkWorkspaces

  // What the latest record's floors let go of every branch (replayed by checkBranch)
  private def expiredBy(
      database: LogStorage,
      latest: (Long, RetentionRecord),
      replays: Seq[Option[LogCatalog]],
      branchesById: Map[String, LogBranch]
  ): Expired =
    val (records, retention) = latest
    val paths                = mutable.Set.empty[String]
    val external             = mutable.Set.empty[(String, Long, Option[Long])]
    // A branch that can't be replayed is reported by checkBranch, and may read any file
    def isDropped(c: LogCatalog) = c
      .branchInfo
      .exists(b => !LogBranches.read(database, b.name).exists(_.id == b.id))
    val known =
      records > 0 &&
        replays
          .filterNot(_.exists(isDropped))
          .forall {
            _.exists { c =>
              try
                val sets = PassPartitionSets(c.relations.setSource).leavingOut(ExpiredSets(c))
                CatalogExpiry.foreachKept(
                  c,
                  floorOf(c, retention, branchesById),
                  c.head,
                  Some(sets)
                )(
                  paths += _,
                  f =>
                    if f.isExternal then
                      external += entryOf(f)
                    else
                      paths += f.path
                )
                true
              catch
                case NonFatal(_) =>
                  false
            }
          }
    if !known then
      always(false)
    else
      new Expired:
        def path(p: String)   = !paths(p)
        def file(f: DataFile) =
          if f.isExternal then
            !external(entryOf(f))
          else
            path(f.path)

  end expiredBy

  /**
    * Why data file `f`'s bytes in `database` don't match its entry, if they don't. Reads the file
    * in chunks, and not at all when its stored size already differs
    */
  def checkDataFile(database: LogStorage, f: DataFile, location: String = ""): Option[CheckIssue] =
    if f.isExternal then
      checkExternalFile(f, location)
    else
      checkOwnFile(database, f)

  // A file outside the database, whose entry always has its size and checksum
  private def checkExternalFile(f: DataFile, location: String): Option[CheckIssue] =
    try
      ExternalFiles.reading(f, location) { source =>
        val (crc, _) = LogFiles.checksumOf(ExternalFiles.chunks(source))
        Option.when(f.checksum.exists(_ != crc))(
          CheckIssue(
            "data_file",
            f.path,
            "fails the checksum of its entry: it was replaced after it was added"
          )
        )
      }
    catch
      case NonFatal(e) =>
        Some(CheckIssue("data_file", f.path, e.getMessage))

  private def checkOwnFile(database: LogStorage, f: DataFile): Option[CheckIssue] =
    def issue(detail: String) = Some(CheckIssue("data_file", f.path, detail))
    def sizeIssue(size: Long) =
      if f.bytes > 0 && size != f.bytes then
        issue(s"is ${size} bytes, but its entry records ${f.bytes}: it was truncated or replaced")
      else
        None
    val info = database.info(f.path)
    info
      .flatMap(i => sizeIssue(i.size))
      .orElse {
        // An entry without a checksum whose size is known needs no read
        if info.isDefined && f.checksum.isEmpty then
          None
        else
          try
            database.readChunks(f.path) match
              case None =>
                issue("is missing")
              case Some(chunks) =>
                val (crc, size) = LogFiles.checksumOf(chunks)
                sizeIssue(size).orElse {
                  if f.checksum.exists(_ != crc) then
                    issue("fails the checksum of its entry: it was replaced or corrupted")
                  else
                    None
                }
          catch
            // Deleted while read
            case NonFatal(e) =>
              if database.info(f.path).isEmpty && database.read(f.path).isEmpty then
                issue("is missing")
              else
                issue(s"can't be read: ${e.getMessage}")
      }

  end checkOwnFile

  // The highest horizon a truncation marked in the log of branch `name` or of its parents
  private def horizonOf(database: LogStorage, name: String): Long =
    val own =
      LogTruncationMarks
        .readAfter(LogBranches.storage(database, name), LogTruncationMarks.Empty)
        .horizon
    LogBranches.read(database, name).fold(own)(b => own.max(horizonOf(database, b.parent)))

  // Reads every log record of the branch, collecting the files and partition sets they name; the
  // first seq, or None when a record can't be read. A truncated log has every batch from its
  // horizon on, and may keep some before it, such as those of a branch's parent
  private def checkLog(
      database: LogStorage,
      storage: LogStorage,
      branch: String,
      issues: mutable.Builder[CheckIssue, Seq[CheckIssue]],
      files: SeenFiles,
      sets: mutable.Map[String, (PartitionSet, Int)],
      records: mutable.Set[String]
  ): Option[Long] =
    val paths = listAll(storage, "log/")
    // Read after the listing, since a truncation marks its horizon before it deletes batches
    var horizon =
      try
        horizonOf(database, branch)
      catch
        case NonFatal(e) =>
          issues +=
            CheckIssue(
              "state",
              s"branch ${branch}",
              s"its truncation marks can't be read, so missing log batches aren't reported: ${e
                  .getMessage}"
            )
          Long.MaxValue
    var ok    = true
    var first = paths
      .headOption
      .flatMap(p =>
        try
          Some(LogStorage.seqOf(p))
        catch
          case NonFatal(_) =>
            None
      )
      .getOrElse(1L)
    var prev = first - 1
    if first > horizon.max(1L) then
      issues +=
        CheckIssue(
          "log",
          paths.head,
          s"is the first of branch ${branch}: versions ${horizon.max(1L)} to ${prev} are missing"
        )
    paths.foreach { path =>
      val seq =
        try
          LogStorage.seqOf(path)
        catch
          case NonFatal(_) =>
            -1L
      if seq < 0 then
        ok = false
        issues += CheckIssue("log", path, s"isn't a log record name (branch ${branch})")
      else
        if seq > prev + 1 && seq <= horizon then
          first = seq
        else if seq != prev + 1 then
          ok = false
          issues +=
            CheckIssue(
              "log",
              path,
              s"follows version ${prev} on branch ${branch}: versions ${prev + 1} to ${seq -
                  1} are missing"
            )
        prev = seq
        def readBatch() =
          val bytes = storage.read(path)
          if bytes.isEmpty then
            if seq >= horizon then
              horizon = horizonOf(database, branch)
            if seq >= horizon then
              throw IllegalStateException("vanished while listed")
            // A truncation deleted it since the listing
            first = seq + 1
          bytes.map(LogBatchCodec.decode)
        try
          readBatch().foreach { batch =>
            // A branch lists its parent's records up to its fork: count each file once
            records += batch.batchId
            batch
              .transactions
              .flatMap(_.operations)
              .foreach { op =>
                CatalogCodec.decode(op) match
                  case AddFiles(_, _, fs) =>
                    fs.foreach(files.add)
                  case CatalogOp.AddDeletes(_, _, _, f) =>
                    files.add(f)
                  case AttachPartitionSet(_, version, s) =>
                    sets(s.path) = (s, version)
                  case _ =>
              }
          }
        catch
          case NonFatal(e) =>
            ok = false
            issues += CheckIssue("log", path, s"on branch ${branch}: ${e.getMessage}")
      end if
    }
    Option.when(ok)(first)

  end checkLog

  // Replays the branch without roots for its state hash, or from its oldest usable root when the
  // log is truncated, then checks each later root against it
  private def checkBranch(
      database: LogStorage,
      storage: LogStorage,
      branch: String,
      branchesById: Map[String, LogBranch],
      first: Option[Long],
      issues: mutable.Builder[CheckIssue, Seq[CheckIssue]],
      files: SeenFiles,
      sets: mutable.Map[String, (PartitionSet, Int)]
  ): (BranchCheck, Option[LogCatalog]) =
    val rootSeqs = LogRootCodec.seqs(storage).sorted
    first match
      case None =>
        (BranchCheck(branch, 0L, None, rootSeqs), None)
      case Some(listed) =>
        var start  = listed
        val replay =
          try
            val whole =
              try
                Option.when(start <= 1)(LogCatalog.open(database, branch = branch, maxRootSeq = 0))
              catch
                // A truncation deleted the first batches since checkLog read them
                case NonFatal(_) if horizonOf(database, branch) > 1 =>
                  start = horizonOf(database, branch)
                  None
            whole.orElse {
              // The oldest root a reader of the truncated log can open from
              val base = LogRootCodec
                .seqs(storage)
                .sorted
                .iterator
                .filter(_ >= start - 1)
                .flatMap { s =>
                  try
                    val c = LogCatalog.open(database, branch = branch, maxRootSeq = s)
                    Option.when(c.root.exists(r => r.seq >= start - 1))(c)
                  catch
                    case NonFatal(_) =>
                      None
                }
                .nextOption()
              if base.isEmpty then
                issues +=
                  CheckIssue(
                    "log",
                    s"branch ${branch}",
                    s"starts at version ${start}, and no root at or after version ${start -
                        1} can be read"
                  )
              base
            }
          catch
            case NonFatal(e) =>
              issues +=
                CheckIssue("state", s"branch ${branch}", s"can't be replayed: ${e.getMessage}")
              None
        replay match
          case None =>
            (BranchCheck(branch, 0L, None, rootSeqs), None)
          case Some(c) =>
            val head = c.head
            val hash = stateHash(c.at(head), s"branch ${branch}", issues)
            issues ++= schemaIssues(c.at(head), s"branch ${branch}")
            val from = c.root.filter(_ => start > 1).fold(0L)(_.seq)
            // Files that deleted batches named: every version the replay holds
            if start > 1 then
              c.relations.foreachFile()((_, _, v) => files.add(v.row.file))
              c.relations
                .partitionSets
                .entries
                .foreach((_, vs) =>
                  vs.foreach(v => sets(v.row.set.path) = (v.row.set, v.row.schemaVersion))
                )
            // Roots a truncated log's reader could have opened from, but that didn't open
            if start > 1 then
              rootSeqs
                .filter(s => s >= start - 1 && s < from)
                .foreach(s =>
                  issues +=
                    CheckIssue(
                      "root",
                      LogStorage.rootPath(s),
                      s"can't be opened (branch ${branch})"
                    )
                )
            val checked = rootSeqs.filter(_ >= from)
            // Readers open from the latest root they can adopt, so it alone also replays the tail
            var adopted = false
            checked
              .reverse
              .map { s =>
                val found = Seq.newBuilder[CheckIssue]
                if checkRoot(
                    database,
                    storage,
                    branch,
                    branchesById,
                    s,
                    c,
                    head,
                    hash,
                    !adopted,
                    found
                  )
                then
                  adopted = true
                s -> found.result()
              }
              .sortBy(_._1)
              .foreach((_, found) => issues ++= found)
            (BranchCheck(branch, head, hash, checked), Some(c))
        end match
    end match

  end checkBranch

  private def segmentIssue(database: LogStorage, s: SegmentRef): Option[String] =
    database.read(s.path) match
      case None =>
        Some(s"its segment ${s.path} is missing")
      case Some(bytes) if PartitionSets.checksum(bytes) != s.checksum =>
        Some(s"its segment ${s.path} fails its checksum")
      case _ =>
        None

  // Checks root `seq`; true when readers can adopt it
  private def checkRoot(
      database: LogStorage,
      storage: LogStorage,
      branch: String,
      branchesById: Map[String, LogBranch],
      seq: Long,
      replay: LogCatalog,
      head: Long,
      headHash: Option[String],
      latest: Boolean,
      issues: mutable.Builder[CheckIssue, Seq[CheckIssue]]
  ): Boolean =
    val path                        = LogStorage.rootPath(seq)
    def issue(detail: String): Unit =
      issues += CheckIssue("root", path, s"${detail} (branch ${branch})")
    try
      val root = CatalogRoots.decode(
        storage.read(path).getOrElse(throw IllegalStateException("vanished while listed"))
      )
      val sets = root
        .tables
        .values
        .flatMap(_.sets)
        .map(_.set)
        .flatMap { s =>
          database.read(s.path) match
            case None =>
              Some(s"its partition set ${s.path} is missing")
            case Some(bytes) if PartitionSets.checksum(bytes) != s.checksum =>
              Some(s"its partition set ${s.path} fails its checksum")
            case _ =>
              None
        }
      val atOpen = root.state.openSegments
      // A root of format 3 opens without its sets, indexes, and commit chunks
      val broken =
        atOpen.flatMap(segmentIssue(database, _)) ++ Option.when(!root.columnar)(sets).toSeq.flatten
      val chunks =
        root.segments.diff(atOpen).flatMap(segmentIssue(database, _)) ++
          Option.when(root.columnar)(sets).toSeq.flatten
      val lazyChunks = OptimizerOptions
        .fromSystem()
        .isEnabled(Optimization.LStoreLazyWorkspaceChunks)
      if broken.nonEmpty || (chunks.nonEmpty && !lazyChunks) then
        (broken ++ chunks).foreach(why => issue(s"is ignored by readers: ${why}"))
        false
      else if chunks.nonEmpty then
        // Readers adopt it and read these only when a read or commit first needs them
        chunks.foreach(why => issue(s"fails the reads and commits that need it: ${why}"))
        true
      else
        // An older root opens on the log up to its seq, so it replays nothing
        val until =
          if latest then
            head
          else
            seq
        val opened =
          if latest then
            database
          else
            LogUpTo(database, seq)
        val withRoot = LogCatalog.open(opened, branch = branch, maxRootSeq = seq)
        if !withRoot.root.exists(_.seq == seq) then
          issue("is ignored by readers")
          false
        else
          // The index alone tells commits which files are live
          root
            .sets
            .foreach(s =>
              s.index
                .foreach { i =>
                  val source = withRoot.relations.setSource
                  val files  = source
                    .scanRoot(s.set)
                    .map(f => IndexedFile(f.id, f.row.since, f.removed))
                    .sortBy(_.id)
                  if source.index(i.segment).files.toSeq != files then
                    issue(s"has an index of other files than its partition set ${s.set.path}")
                }
            )
          // An expired version may have lost its partition sets, and is compared if it didn't
          val unread   = Seq.newBuilder[CheckIssue]
          val expected = stateHash(replay.at(seq), path, unread)
          // The latest root reads the head, which the branch check covers
          if !latest then
            issues ++= schemaIssues(withRoot.at(until), path)
          val actual = stateHash(withRoot.at(seq), path, unread)
          val found  = unread.result()
          // Reads the floors after the failure, so a pass that ran meanwhile counts
          if found.nonEmpty && !hasExpired(replay, seq, branchesById) then
            issues ++= found
          if expected.isDefined && actual.isDefined && expected != actual then
            issue(s"gives reads at its version that differ from full replay")
          // A root replaces replay up to its seq, so the commits and changes that commit
          // validation reads must match too, and for the latest root, every later version
          val (w, r) = (withRoot.at(until), replay.at(until))
          if latest then
            val later = stateHash(w, path, issues)
            if later.isDefined && headHash.isDefined && later != headHash then
              issue(s"gives reads at version ${head} that differ from full replay")
          def changes(v: CatalogView) = v.tables.map((id, _) => id -> v.change(id)).toSeq
          // Commits below the horizon may be pruned from a root
          def commits(v: CatalogView)          = v.commits.filter(_._2.seq >= r.horizon).toSeq
          def workspaceChanges(v: CatalogView) = v
            .workspaces
            .flatMap((id, _) =>
              Iterator.single((id, "", v.change(id))) ++
                v.pathChanges(id, "").map((p, s) => (id, p, s))
            )
          if commits(w) != commits(r) || changes(w) != changes(r) ||
            !workspaceChanges(w).sameElements(workspaceChanges(r))
          then
            issue(
              s"gives commits, table changes, or workspace changes at version ${until} that differ from full replay"
            )
          for
            e <- expected
            r <- root.stateHash
            if r != e
          do
            issue(s"records state hash ${r}, but full replay at its version gives ${e}")
          true
        end if
      end if
    catch
      case NonFatal(e) =>
        issue(s"can't be read: ${e.getMessage}")
        false
    end try

  end checkRoot

  // Whether version `seq` of branch `c` is below the floor of the catalog or of some table, and no
  // snapshot retains it
  private def hasExpired(c: LogCatalog, seq: Long, branchesById: Map[String, LogBranch]): Boolean =
    try
      val floor = floorOf(c, RetentionRecord.latest(c.database)._2, branchesById)
      seq <
        (floor.tables.values.toSeq :+ floor.floor).max &&
        !c.latest.snapshots.exists((_, s) => s.seq == seq && s.table.isEmpty)
    catch
      // A record that can't be read is reported on its own, and its floors are unknown
      case NonFatal(_) =>
        true

  /**
    * The schema rules `view` breaks: a table in a schema that doesn't exist, a table name taken
    * twice in one schema, and a schema name that is reserved or taken twice ignoring ASCII case
    */
  def schemaIssues(view: CatalogView, what: String): Seq[CheckIssue] =
    try
      val schemas                               = view.schemaRows
      val live                                  = schemas.map(_._1).toSet
      val tables                                = view.tables.toSeq
      def schemaLabel(s: Option[LogId]): String = s.fold("main")(id => s"schema ${id}")
      val missing                               = tables.collect {
        case (id, row) if row.schema.exists(s => !live.contains(s)) =>
          CheckIssue(
            "schema",
            what,
            s"table ${id} (${row.name}) is in ${schemaLabel(row.schema)}, which doesn't exist"
          )
      }
      val takenTwice =
        tables
          .groupBy((_, row) => (row.schema, row.name))
          .collect {
            case ((schema, name), ts) if ts.size > 1 =>
              CheckIssue(
                "schema",
                what,
                s"tables ${ts.map(_._1).sorted.mkString(", ")} share the name '${name}' in " +
                  schemaLabel(schema)
              )
          }
          .toSeq
      val reserved = schemas.collect {
        case (id, n) if CatalogSemantics.reservedSchemaName(n) =>
          CheckIssue("schema", what, s"schema ${id} has the reserved name '${n}'")
      }
      val sameName =
        schemas
          .groupBy((_, n) => CatalogSemantics.foldCase(n))
          .collect {
            case (n, ss) if ss.size > 1 =>
              CheckIssue(
                "schema",
                what,
                s"schemas ${ss.map(_._1).sorted.mkString(", ")} share the name '${n}'"
              )
          }
          .toSeq
      missing ++ takenTwice ++ reserved ++ sameName
    catch
      case NonFatal(e) =>
        Seq(
          CheckIssue("state", what, s"can't list schemas at version ${view.seq}: ${e.getMessage}")
        )

  private def stateHash(
      view: CatalogView,
      what: String,
      issues: mutable.Builder[CheckIssue, Seq[CheckIssue]]
  ): Option[String] =
    try
      Some(CatalogStateHash.of(view))
    catch
      case NonFatal(e) =>
        issues +=
          CheckIssue("state", what, s"can't be read at version ${view.seq}: ${e.getMessage}")
        None

  private def listAll(storage: LogStorage, prefix: String): Seq[String] =
    val found = Seq.newBuilder[String]
    var after = Option.empty[String]
    var done  = false
    while !done do
      val page = storage.list(prefix, after)
      found ++= page
      after = page.lastOption
      done = page.isEmpty
    found.result()

end LogCatalogCheck

/**
  * `base` without the log batches above `maxSeq`, on any branch: a catalog opened on it from the
  * root at `maxSeq` replays nothing
  */
private class LogUpTo(base: LogStorage, maxSeq: Long) extends LogStorage:
  // Truncation marks are hidden too: a later truncation's horizon may be above `maxSeq`, so a
  // reader at `maxSeq` would take its head for a gap
  private def hidden(path: String): Boolean =
    val i = path.lastIndexOf("log/")
    if path.startsWith(LogTruncationMarks.Folder) || path.contains(s"/${LogTruncationMarks.Folder}")
    then
      true
    else if i < 0 || i > 0 && path(i - 1) != '/' then
      false
    else
      val log = path.substring(i)
      LogStorage.isLogPath(log) && LogStorage.seqOf(log) > maxSeq

  override def read(path: String): Option[Array[Byte]] =
    if hidden(path) then
      None
    else
      base.read(path)

  override def readRange(path: String, offset: Long, length: Long): Option[Array[Byte]] =
    if hidden(path) then
      None
    else
      base.readRange(path, offset, length)

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = base
    .list(prefix, after, limit)
    .filterNot(hidden)

  override def info(path: String): Option[LogFileInfo] =
    if hidden(path) then
      None
    else
      base.info(path)

  // Opening a catalog only reads
  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean = unsupported(path)
  override def put(path: String, bytes: Array[Byte]): Unit            = unsupported(path)
  override def delete(path: String): Unit                             = unsupported(path)

  private def unsupported(path: String): Nothing =
    throw StatusCode.UNEXPECTED_STATE.newException(s"check doesn't write: ${path}")

end LogUpTo
