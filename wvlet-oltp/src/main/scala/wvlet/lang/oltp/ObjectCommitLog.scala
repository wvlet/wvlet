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
import wvlet.lang.lstore.LogOperation
import wvlet.lang.lstore.LogState
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTransaction
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.LongValue
import wvlet.lang.lstore.LogValue.StringValue
import wvlet.lang.lstore.ParallelCalls
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import java.nio.charset.StandardCharsets
import java.util.Base64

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
  * resolves a lost answer by reading the object back.
  *
  * Opening the log commits a claim. An append commits only while its writer's claim is the newest
  * one and its versions follow the last (`formal/WvletFormal/Oltp/ObjectLog.lean`), so a writer
  * that opens the log takes it over: the previous writer's next append fails with `LOG_FENCED`,
  * which stops its store. An append whose result stays unknown stops the store too; the next open
  * reads whether it landed.
  *
  * The log is replayed whole into memory, and its objects are never deleted: [[truncateBefore]]
  * drops records from memory only.
  */
class ObjectCommitLog private (
    storage: LogStorage,
    val format: ObjectLogFormat,
    val writerId: String,
    parallel: ParallelCalls
) extends CommitLog:
  import ObjectCommitLog.*

  private val records = MemoryCommitLog()

  // The writer of the newest claim
  @volatile
  private var holder = ""

  private val follower = Follower(
    storage,
    LogState { (tx, _) =>
      changeOf(tx) match
        case Change.Claim(w) =>
          holder = w
        case Change.Append(_, rs) =>
          records.append(rs)
    },
    Some(paths => parallel(paths.size)(i => storage.read(paths(i))))
  )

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

  private val committer = Committer(storage, follower, rules, writerId)

  private def open(): Unit =
    follower.catchUpProbing()
    commit(claimOf(writerId), "the claim")

  private def commit(op: LogOperation, what: String): Unit =
    committer.submit(LogTransaction(ULID.newULIDString, writerId, Map.empty, Nil, Seq(op))) match
      case CommitResult.Committed(_) =>
        ()
      case CommitResult.Conflict(reason) if holder != writerId =>
        throw StatusCode.LOG_FENCED.newException(s"Cannot commit ${what}: ${reason}")
      case CommitResult.Conflict(reason) =>
        throw StatusCode.INTERNAL_ERROR.newException(s"Cannot commit ${what}: ${reason}")
      case CommitResult.Unknown(_) =>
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

  override def append(rs: IndexedSeq[TxnRecord]): Unit =
    if rs.nonEmpty then
      commit(appendOf(writerId, rs), s"versions ${rs.head.version} to ${rs.last.version}")

  override def readFrom(version: Long): Iterator[TxnRecord] = records.readFrom(version)
  override def lastVersion: Long                            = records.lastVersion
  override def truncateBefore(version: Long): Unit          = records.truncateBefore(version)

end ObjectCommitLog

object ObjectCommitLog:
  /** The version of the layout: `format.json`, and the operations in `log/` */
  val LayoutVersion: Int = 1

  private val FormatPath   = "format.json"
  private val formatWeaver = Weaver.of[ObjectLogFormat]

  // Operation tags of the log's transactions, which hold one operation each
  private val ClaimTag  = 1
  private val AppendTag = 2

  private enum Change:
    case Claim(writer: String)
    case Append(writer: String, records: IndexedSeq[TxnRecord])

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
      // Log values have no binary type
      StringValue(Base64.getEncoder.encodeToString(TxnRecordCodec.encode(rs)))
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
        val rs =
          try
            TxnRecordCodec.decodeAll(Base64.getDecoder.decode(data))
          catch
            case e: IllegalArgumentException =>
              throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"Invalid append ${tx.txId}", e)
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
    * @param parallel
    *   reads the batches of a long log
    * @throws wvlet.lang.api.WvletLangException
    *   UNSUPPORTED_LOG_FORMAT for a log of another layout or content. Nothing is changed then
    */
  def open(
      storage: LogStorage,
      content: String,
      writerId: String = ULID.newULIDString,
      parallel: ParallelCalls = ParallelCalls.sequential
  ): ObjectCommitLog =
    val format = readFormat(storage).getOrElse {
      val mine  = ObjectLogFormat(LayoutVersion, ULID.newULIDString, content)
      val bytes = formatWeaver.toJson(mine).getBytes(StandardCharsets.UTF_8)
      if storage.putOwnIfAbsent(FormatPath, bytes) then
        mine
      else
        // Another process created the log first
        readFormat(storage).getOrElse(
          throw StatusCode.UNEXPECTED_STATE.newException(s"Could not create ${FormatPath}")
        )
    }
    if format.version != LayoutVersion || format.content != content then
      throw StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(
          s"The log holds ${format.content} in layout ${format.version}, but this build reads " +
            s"${content} in layout ${LayoutVersion}"
        )
    val log = ObjectCommitLog(storage, format, writerId, parallel)
    log.open()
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
