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

/**
  * A field value in a log record. The set is small and fixed so that the encoding never depends on
  * a Scala type's shape
  */
enum LogValue:
  case NullValue
  case BoolValue(v: Boolean)
  case LongValue(v: Long)
  case DoubleValue(v: Double)
  case StringValue(v: String)
  case ArrayValue(elems: Seq[LogValue])

/**
  * A change to the store. `tag` names the operation and is never reused for another one; its
  * meaning belongs to the store's consumer, which rejects tags it doesn't know.
  */
case class LogOperation(tag: Int, fields: Seq[LogValue])

/** A condition on what a transaction read; it must still hold at the version before the commit */
case class LogCondition(tag: Int, fields: Seq[LogValue])

/**
  * A set of operations committed at one version or not at all.
  *
  * @param reads
  *   the version of each other log this transaction read, by its location, recorded but not checked
  */
case class LogTransaction(
    txId: String,
    author: String,
    reads: Map[String, Long],
    conditions: Seq[LogCondition],
    operations: Seq[LogOperation]
)

/**
  * The content of one `log/<seq>` file: transactions that commit together.
  *
  * @param batchId
  *   unique per batch, so a committer whose write timed out can tell its own batch from another
  * @param timeMillis
  *   the committer's wall time, but at least the previous batch's time + 1 ms, so times increase
  *   strictly along a log; recorded so that replay never reads a clock
  */
case class LogBatch(
    batchId: String,
    committerId: String,
    timeMillis: Long,
    transactions: Seq[LogTransaction]
)
