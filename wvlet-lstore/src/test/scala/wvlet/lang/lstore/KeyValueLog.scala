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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.lstore.LogValue.*

/**
  * A log consumer for the tests: one relation of string keys and long values, written by `put` and
  * `delete`, with `expect(key, value)` conditions (None: the key is absent).
  */
object KeyValueLog:
  val putTag    = 1
  val deleteTag = 2
  val expectTag = 1

  def put(key: String, value: Long): LogOperation = LogOperation(
    putTag,
    Seq(StringValue(key), LongValue(value))
  )

  def delete(key: String): LogOperation = LogOperation(deleteTag, Seq(StringValue(key)))

  def expect(key: String, value: Option[Long]): LogCondition = LogCondition(
    expectTag,
    Seq(StringValue(key), value.map(LongValue(_)).getOrElse(NullValue))
  )

  def tx(
      id: String,
      ops: Seq[LogOperation],
      conditions: Seq[LogCondition] = Seq.empty
  ): LogTransaction = LogTransaction(id, "test", Map.empty, conditions, ops)

  /** The effect of one transaction on a map of current values; None for a removed key */
  def effects(tx: LogTransaction): Seq[(String, Option[Long])] = tx
    .operations
    .map {
      case LogOperation(`putTag`, Seq(StringValue(k), LongValue(v))) =>
        k -> Some(v)
      case LogOperation(`deleteTag`, Seq(StringValue(k))) =>
        k -> None
      case op =>
        throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Unknown operation: ${op}")
    }

  /** Whether the conditions of `tx` hold where `current` gives each key's value */
  def conditionsHold(tx: LogTransaction, current: String => Option[Long]): Boolean = tx
    .conditions
    .forall {
      case LogCondition(`expectTag`, Seq(StringValue(k), NullValue)) =>
        current(k).isEmpty
      case LogCondition(`expectTag`, Seq(StringValue(k), LongValue(v))) =>
        current(k).contains(v)
      case c =>
        throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Unknown condition: ${c}")
    }

  /** A state, follower, and committer over `storage` */
  class Node(
      val storage: LogStorage,
      committerId: String = "test",
      maxBatch: Int = 256,
      clock: () => Long = () => System.currentTimeMillis(),
      backoff: CommitBackoff = CommitBackoff(),
      sleep: Long => Unit = _ => ()
  ):
    val relation = LogRelation[String, Long]("kv")
    val state    = LogState { (tx, seq) =>
      effects(tx).foreach {
        case (k, Some(v)) =>
          relation.upsert(k, v, seq)
        case (k, None) =>
          relation.remove(k, seq)
      }
    }

    val follower = Follower(storage, state)

    val rules: CommitRules =
      (baseSeq, earlier, tx) =>
        val view    = relation.at(baseSeq)
        val overlay = earlier.flatMap(effects).toMap
        if conditionsHold(tx, k => overlay.getOrElse(k, view.lookup(k))) then
          None
        else
          Some(s"${tx.txId}: a condition failed at seq ${baseSeq}")

    val committer = Committer(
      storage,
      follower,
      rules,
      committerId,
      maxBatch = maxBatch,
      clock = clock,
      backoff = backoff,
      sleep = sleep
    )

    /** Values visible at `seq` */
    def at(seq: Long): Map[String, Long] = relation.at(seq).scan().toMap

  end Node

  /** Every batch in `storage`, in seq order, checking that seqs have no gap */
  def readLog(storage: LogStorage): Seq[(Long, LogBatch)] =
    val paths = storage.list("log/", limit = Int.MaxValue)
    val seqs  = paths.map(LogStorage.seqOf)
    if seqs != (1L to seqs.size.toLong) then
      throw StatusCode.UNEXPECTED_STATE.newException(s"The log has gaps: ${seqs}")
    paths.map(p => LogStorage.seqOf(p) -> LogBatchCodec.decode(storage.read(p).get))

  /**
    * Replays the log naively, keeping the whole state after every seq, and checks that each
    * transaction's conditions held where the log put it. Returns the state at each seq from 0
    */
  def naiveStates(log: Seq[(Long, LogBatch)]): IndexedSeq[Map[String, Long]] =
    log
      .scanLeft(Map.empty[String, Long]) { case (state, (seq, batch)) =>
        batch
          .transactions
          .foldLeft(state) { (s, tx) =>
            if !conditionsHold(tx, s.get) then
              throw StatusCode
                .UNEXPECTED_STATE
                .newException(s"${tx.txId} committed at ${seq} with a failed condition")
            effects(tx).foldLeft(s) {
              case (m, (k, Some(v))) =>
                m.updated(k, v)
              case (m, (k, None)) =>
                m - k
            }
          }
      }
      .toIndexedSeq

end KeyValueLog
