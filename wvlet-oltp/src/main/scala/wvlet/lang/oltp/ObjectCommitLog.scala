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
package wvlet.lang.oltp

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.CommitRules
import wvlet.lang.lstore.Committer
import wvlet.lang.lstore.Follower
import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogOperation
import wvlet.lang.lstore.LogRoot
import wvlet.lang.lstore.LogRoots
import wvlet.lang.lstore.LogState
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTransaction
import wvlet.lang.lstore.LogTruncationMarks
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.ArrayValue
import wvlet.lang.lstore.LogValue.LongValue
import wvlet.lang.lstore.LogValue.StringValue
import wvlet.lang.lstore.ParallelCalls
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import scala.annotation.tailrec
import scala.util.control.NonFatal

/**
  * What `format.json` says of a log on an object store
  *
  * @param version
  *   the version of the log's layout
  * @param id
  *   made with the log, so state derived from it can name it
  * @param content
  *   the consumer and the format of its rows, such as `wvlet-jobs/3`
  */
case class ObjectLogFormat(version: Int, id: String, content: String)

/**
  * A [[CommitLog]] whose commit point is an object store (S3, GCS, or Azure), without log nodes:
  * each append is one conditional create of `log/<seq>`, by the committer of `wvlet-lstore`, which
  * resolves a lost answer by putting the same bytes again.
  *
  * Opening the log commits a claim. An append commits only while its writer's claim is the newest
  * one and its versions follow the last (`formal/WvletFormal/Oltp/ObjectLog.lean`), so a writer
  * that opens the log takes it over: the previous writer's next append fails with `LOG_FENCED`,
  * which stops its store. An append whose result stays unknown stops the store too; the next open
  * reads whether it landed.
  *
  * Every `checkpointInterval` objects it writes a checkpoint, a root that holds the live rows, in
  * the background. Opening starts from the latest one, and [[LogRoots]] deletes the objects that
  * the two latest cover after the grace period. [[truncateBefore]] drops records from memory only.
  */
class ObjectCommitLog private (
    storage: LogStorage,
    val format: ObjectLogFormat,
    val writerId: String,
    parallel: ParallelCalls,
    checkpointInterval: Int,
    clock: () => Long
) extends CommitLog
    with LogSupport:
  import ObjectCommitLog.*

  private val readAll: Seq[String] => Seq[Option[Array[Byte]]] =
    paths => parallel(paths.size)(i => storage.read(paths(i)))

  private val roots = LogRoots(storage, decodeCheckpoint, Some(readAll), clock)

  // The checkpoint this log opened from, until the first append: its rows are a copy of the store's
  @volatile
  private var opened = roots.latest()

  override def checkpoint: Option[TxnRecord] = opened.map(_.state.toRecord)

  // The records after the checkpoint this log opened from
  private val records = MemoryCommitLog(opened.fold(0L)(_.state.version))

  // What a checkpoint of the last batch applied would hold
  @volatile
  private var current = opened.fold(Snapshot("", 0, Map.empty))(_.state)

  // The writer of the newest claim
  private def holder: String = current.holder

  private val state = LogState { (tx, _) =>
    changeOf(tx) match
      case Change.Claim(w) =>
        current = current.copy(holder = w)
      case Change.Append(_, rs) =>
        records.append(rs)
        current = current.append(rs)
  }

  private val follower = Follower(storage, state, Some(readAll), clock = clock)

  private var checkpointedSeq = opened.fold(0L)(_.seq)
  private val checkpointing   = AtomicBoolean(false)
  // Started with the first checkpoint
  @volatile
  private var checkpointer = Option.empty[ExecutorService]

  private val rules: CommitRules =
    new CommitRules:
      override def validate(
          baseSeq: Long,
          earlier: Seq[LogTransaction],
          tx: LogTransaction
      ): Option[String] =
        changeOf(tx) match
          case Change.Claim(_) =>
            None
          case Change.Append(w, _) if w != holder =>
            Some(s"writer ${holder} took over the log from ${w}")
          case Change.Append(_, rs) if rs.head.version != records.lastVersion + 1 =>
            Some(s"version ${rs.head.version} doesn't follow ${records.lastVersion}")
          case _ =>
            None

      // A transaction is validated against the log alone
      override def defers(earlier: Seq[LogTransaction], tx: LogTransaction): Boolean =
        earlier.nonEmpty

  private val committer = Committer(storage, follower, rules, writerId, clock = clock)

  private def open(): Unit =
    opened.foreach(o => state.adopt(o.seq, o.timeMillis)(()))
    follower.catchUpProbing()
    commit(claimOf(writerId), "the claim")

  private def commit(op: LogOperation, what: String): Unit =
    committer.submit(LogTransaction(ULID.newULIDString, writerId, Map.empty, Nil, Seq(op))) match
      case CommitResult.Committed(seq) =>
        if seq - checkpointedSeq >= checkpointInterval && checkpointing.compareAndSet(false, true)
        then
          checkpointedSeq = seq
          val root = currentCheckpoint()
          if checkpointer.isEmpty then
            checkpointer = Some(
              Executors.newSingleThreadExecutor { r =>
                val t = Thread(r, "oltp-log-checkpoint")
                t.setDaemon(true)
                t
              }
            )
          checkpointer.foreach(_.execute(() => writeCheckpoint(root)))
      case CommitResult.Conflict(reason) if holder != writerId =>
        throw StatusCode.LOG_FENCED.newException(s"Cannot commit ${what}: ${reason}")
      case CommitResult.Conflict(reason) =>
        throw StatusCode.INTERNAL_ERROR.newException(s"Cannot commit ${what}: ${reason}")
      case CommitResult.Unknown(_, _) if isTruncated =>
        // Only the log's owner truncates it
        throw StatusCode
          .LOG_FENCED
          .newException(s"Cannot commit ${what}: another writer took over the log and truncated it")
      case CommitResult.Unknown(_, _) =>
        val cause = committer.stoppedBy
        val code  = cause
          .collect { case e: WvletLangException =>
            e.statusCode
          }
          .getOrElse(StatusCode.INTERNAL_ERROR)
        throw code.newException(
          s"${what} may not have reached the log; open the log again to see" +
            cause.map(e => s" (${e.getMessage})").getOrElse(""),
          cause.orNull
        )

  /** Whether a truncation passed this writer, which was idle or suspended for days */
  private def isTruncated: Boolean =
    committer
      .stoppedBy
      .exists {
        case e: WvletLangException =>
          e.statusCode == StatusCode.UNEXPECTED_STATE
        case _ =>
          false
      } && {
      try
        isDeleted(state.appliedSeq + 1)
      catch
        case NonFatal(_) =>
          false
    }

  private def isDeleted(seq: Long): Boolean = LogTruncationMarks
    .readAfter(storage, LogTruncationMarks.Empty, Some(readAll))
    .deleted(seq)

  // When the log last showed that this writer owns it
  @volatile
  private var ownedAt = clock()

  /**
    * Whether this writer still owns the log, so that a server which writes little can find out that
    * another one took over. Reads the next object, or the truncation marks too after a day, and
    * throws when it can't. It applies nothing: only the committing thread may
    */
  def isOwned(): Boolean =
    val now = clock()
    @tailrec
    def ownsFrom(seq: Long): Boolean =
      storage.read(LogStorage.logPath(seq)) match
        // An append of this writer that isn't applied yet, or never will be. A claim may follow it
        case Some(bytes) =>
          LogBatchCodec.decode(bytes).transactions.forall(_.author == writerId) && ownsFrom(seq + 1)
        case None =>
          now - ownedAt < Follower.DefaultGapCheckMillis || !isDeleted(seq)
    val owned = holder == writerId && ownsFrom(state.appliedSeq + 1)
    if owned then
      ownedAt = now
    owned

  // Only the committing thread applies batches, so on it all of these are of one seq
  private def currentCheckpoint(): () => LogRoot = encodeCheckpoint(
    state.appliedSeq,
    state.appliedTimeMillis,
    current
  )

  /** Whether a checkpoint is being written, for tests */
  private[oltp] def isCheckpointing: Boolean = checkpointing.get()

  /** Writes a checkpoint of the last commit before it returns, for tests */
  private[oltp] def checkpointNow(): Boolean = roots.put(currentCheckpoint()())

  // The log is whole without it, so a failure only leaves more to read and to store
  private def writeCheckpoint(root: () => LogRoot): Unit =
    try
      roots.put(root())
      val deleted = roots.cleanUp()
      debug(s"Wrote a checkpoint of the log, and deleted ${deleted} objects")
    catch
      case NonFatal(e) =>
        warn(s"Failed to write a checkpoint of the log or to delete old objects: ${e.getMessage}")
    finally
      checkpointing.set(false)

  /** Waits for a checkpoint under way */
  override def close(): Unit = checkpointer.foreach { e =>
    e.shutdown()
    e.awaitTermination(CloseWaitMillis, TimeUnit.MILLISECONDS)
  }

  override def append(rs: IndexedSeq[TxnRecord]): Unit =
    if rs.nonEmpty then
      opened = None
      commit(appendOf(writerId, rs), s"versions ${rs.head.version} to ${rs.last.version}")

  override def readFrom(version: Long): Iterator[TxnRecord] = records.readFrom(version)
  override def lastVersion: Long                            = records.lastVersion
  override def truncateBefore(version: Long): Unit          = records.truncateBefore(version)

end ObjectCommitLog

object ObjectCommitLog:
  /** The version of the layout: `format.json`, and the operations in `log/` */
  val LayoutVersion: Int = 1

  /**
    * How many objects follow a checkpoint before the next: opening reads at most about this many,
    * and each checkpoint writes every live row
    */
  val DefaultCheckpointInterval: Int = 1000

  private val CheckpointVersion = 1
  private val CloseWaitMillis   = 10000L

  private val FormatPath   = "format.json"
  private val formatWeaver = Weaver.of[ObjectLogFormat]

  // Operation tags of the log's transactions, which hold one operation each
  private val ClaimTag  = 1
  private val AppendTag = 2

  private enum Change:
    case Claim(writer: String)
    case Append(writer: String, records: IndexedSeq[TxnRecord])

  /** The log's state: the writer of the newest claim, the last version, and the live rows */
  private case class Snapshot(holder: String, version: Long, rows: Map[Bytes, Bytes]):
    def toRecord: TxnRecord = TxnRecord(version, rows.map((k, v) => Write(k, Some(v))).toIndexedSeq)

    def append(rs: IndexedSeq[TxnRecord]): Snapshot =
      val next =
        rs.iterator
          .flatMap(_.writes)
          .foldLeft(rows) {
            case (m, Write(k, Some(v))) =>
              m.updated(k, v)
            case (m, Write(k, None)) =>
              m.removed(k)
          }
      copy(version = rs.last.version, rows = next)

  // Encoded when called, off the commit path
  private def encodeCheckpoint(seq: Long, timeMillis: Long, s: Snapshot): () => LogRoot =
    () =>
      LogRoot(
        seq,
        CheckpointVersion,
        ArrayValue(Seq(LongValue(timeMillis), StringValue(s.holder), recordsValue(Seq(s.toRecord))))
      )

  private def decodeCheckpoint(root: LogRoot): (Long, Snapshot) =
    root.payload match
      case ArrayValue(Seq(LongValue(time), StringValue(holder), StringValue(data)))
          if root.version == CheckpointVersion =>
        decodeRecords(data, s"checkpoint ${root.seq}") match
          case IndexedSeq(r) if r.writes.forall(!_.isDelete) =>
            time -> Snapshot(holder, r.version, r.writes.map(w => w.key -> w.value.get).toMap)
          case _ =>
            throw StatusCode
              .CORRUPTED_LOG_RECORD
              .newException(s"Checkpoint ${root.seq} doesn't hold the rows of one version")
      case _ =>
        throw StatusCode
          .UNSUPPORTED_LOG_FORMAT
          .newException(s"This build doesn't know the format of checkpoint ${root.seq}")

  // Log values have no binary type
  private def recordsValue(rs: Seq[TxnRecord]): LogValue = StringValue(
    Base64.getEncoder.encodeToString(TxnRecordCodec.encode(rs))
  )

  private def decodeRecords(data: String, what: String): IndexedSeq[TxnRecord] =
    try
      TxnRecordCodec.decodeAll(Base64.getDecoder.decode(data))
    catch
      case e: IllegalArgumentException =>
        throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"Invalid ${what}", e)

  private def claimOf(writer: String): LogOperation = LogOperation(
    ClaimTag,
    Seq(StringValue(writer))
  )

  private def appendOf(writer: String, rs: IndexedSeq[TxnRecord]): LogOperation = LogOperation(
    AppendTag,
    Seq(
      StringValue(writer),
      LongValue(rs.head.version),
      LongValue(rs.size.toLong),
      recordsValue(rs)
    )
  )

  private def changeOf(tx: LogTransaction): Change =
    tx.operations match
      case Seq(LogOperation(ClaimTag, Seq(StringValue(w)))) =>
        Change.Claim(w)
      case Seq(
            LogOperation(
              AppendTag,
              Seq(StringValue(w), LongValue(first), LongValue(count), StringValue(data))
            )
          ) =>
        val rs = decodeRecords(data, s"append ${tx.txId}")
        if rs.isEmpty || rs.size != count || rs.zipWithIndex.exists(_.version != first + _) then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"Append ${tx.txId} doesn't hold ${count} versions from ${first}")
        Change.Append(w, rs)
      case _ =>
        throw StatusCode
          .UNSUPPORTED_LOG_FORMAT
          .newException(s"Transaction ${tx.txId} has operations this build doesn't know")

  /**
    * Opens the log in `storage` as its only writer, creating it when `storage` is empty, and
    * returns once the claim is in the log.
    *
    * @param content
    *   the consumer and its row format; a log of another content is refused
    * @param upgrades
    *   older contents whose rows `content` can hold as they are. Such a log is relabeled as
    *   `content` once this writer owns it, so older builds refuse it from then on
    * @param parallel
    *   reads the batches of a long log
    * @param checkpointInterval
    *   how many objects follow a checkpoint before the next
    * @throws wvlet.lang.api.WvletLangException
    *   UNSUPPORTED_LOG_FORMAT for a log of another layout or content. Nothing is changed then
    */
  def open(
      storage: LogStorage,
      content: String,
      writerId: String = ULID.newULIDString,
      parallel: ParallelCalls = ParallelCalls.sequential,
      checkpointInterval: Int = DefaultCheckpointInterval,
      clock: () => Long = () => System.currentTimeMillis(),
      upgrades: Set[String] = Set.empty
  ): ObjectCommitLog =
    def bytesOf(f: ObjectLogFormat) = formatWeaver.toJson(f).getBytes(StandardCharsets.UTF_8)
    val found                       = readFormat(storage).getOrElse {
      val mine = ObjectLogFormat(LayoutVersion, ULID.newULIDString, content)
      if storage.putOwnIfAbsent(FormatPath, bytesOf(mine)) then
        mine
      else
        // Another process created the log first
        readFormat(storage).getOrElse(
          throw StatusCode.UNEXPECTED_STATE.newException(s"Could not create ${FormatPath}")
        )
    }
    if found.version != LayoutVersion || (found.content != content && !upgrades(found.content)) then
      throw StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(
          s"The log holds ${found.content} in layout ${found.version}, but this build reads " +
            s"${content} in layout ${LayoutVersion}"
        )
    val format = found.copy(content = content)
    val log    = ObjectCommitLog(storage, format, writerId, parallel, checkpointInterval, clock)
    log.open()
    if found != format then
      // Before the first append of this writer
      storage.put(FormatPath, bytesOf(format))
    log

  end open

  private def readFormat(storage: LogStorage): Option[ObjectLogFormat] = storage
    .read(FormatPath)
    .map { b =>
      try
        formatWeaver.fromJson(String(b, StandardCharsets.UTF_8))
      catch
        case e: Exception =>
          throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Unreadable ${FormatPath}", e)
    }

end ObjectCommitLog
