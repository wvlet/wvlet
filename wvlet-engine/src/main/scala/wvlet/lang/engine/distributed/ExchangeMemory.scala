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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.exec.MemoryPool

import java.util.concurrent.atomic.AtomicLong

/**
  * The bytes of exchange pages that one worker's [[ExchangeBuffer]]s hold in memory, against the
  * worker's share for them (`limitBytes`). The bytes are also counted in `pool`, when given, with
  * the queries' reservations.
  */
final class ExchangeMemory(val limitBytes: Long, pool: MemoryPool = null):
  private val held = AtomicLong(0L)

  /** Bytes held now */
  def bytes: Long = held.get()

  /** Whether the buffers hold more than `limitBytes` */
  def isOver: Boolean = held.get() > limitBytes

  private[distributed] def add(delta: Long): Unit =
    if delta != 0 then
      held.addAndGet(delta)
      if pool != null then
        pool.holdOutsideQueries(delta)

object ExchangeMemory:
  /** Counting with no limit and no pool */
  def Unlimited: ExchangeMemory = ExchangeMemory(Long.MaxValue)
