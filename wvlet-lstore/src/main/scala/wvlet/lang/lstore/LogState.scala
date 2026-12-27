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

/**
  * Gives the operations of a log their meaning: applies one committed transaction to the consumer's
  * relations. It must be deterministic (no clock, random value, or hash iteration order), and must
  * throw UNSUPPORTED_LOG_FORMAT for an operation tag it doesn't know.
  */
trait LogApplier:
  def apply(tx: LogTransaction, seq: Long): Unit

  /**
    * Applies every transaction of the batch at `seq`. Override it when the batch's time or a
    * transaction's position in the batch matters
    */
  def applyBatch(batch: LogBatch, seq: Long): Unit = batch.transactions.foreach(apply(_, seq))

  /**
    * Reads what applying the batch at `seq` needs, before it changes anything: a failure here
    * leaves the state as it was, so the batch can be applied again
    */
  def prepare(batch: LogBatch, seq: Long): Unit = ()

/**
  * The state replayed from a log. Batches are applied in seq order, and `appliedSeq` is published
  * only after every relation has the batch, so a reader that takes `appliedSeq` once and reads at
  * it never sees half a batch and needs no lock.
  */
class LogState(applier: LogApplier):
  @volatile
  private var applied = 0L

  @volatile
  private var failure: Throwable = null

  @volatile
  private var lastTime = Long.MinValue

  /** The last seq whose batch is fully applied; 0 before the first batch */
  def appliedSeq: Long = applied

  /** The time of the batch at [[appliedSeq]]; Long.MinValue before the first batch */
  def appliedTimeMillis: Long = lastTime

  /** Runs `body` while no batch is being applied */
  def exclusive[A](body: => A): A = synchronized(body)

  /**
    * Starts the state at `seq`, whose batch had time `timeMillis`, after `load` filled every
    * relation with the state at `seq` (a root). Only before any batch is applied
    */
  def adopt(seq: Long, timeMillis: Long)(load: => Unit): Unit = synchronized {
    if applied != 0 || failure != null then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"A root can't be adopted after seq ${applied} is applied")
    load
    lastTime = timeMillis
    applied = seq
  }

  /**
    * Applies the batch at `seq` if it is the next one. Returns false when `seq` is already applied,
    * as happens when a committer and a follower both see the same batch.
    *
    * If the applier fails, the state stops at the last full batch and every later call fails: the
    * relations may hold part of the failed batch, which reads at `appliedSeq` don't see, and
    * applying it again would apply that part twice.
    */
  def applyNext(batch: LogBatch, seq: Long): Boolean = synchronized {
    if failure != null then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"Log state stopped at seq ${applied}: ${failure.getMessage}", failure)
    if seq <= applied then
      false
    else if seq != applied + 1 then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"Batch ${seq} applied before batch ${applied + 1}")
    else
      applier.prepare(batch, seq)
      try
        applier.applyBatch(batch, seq)
      catch
        case e: Throwable =>
          failure = e
          throw e
      lastTime = batch.timeMillis
      applied = seq
      true
  }

end LogState
