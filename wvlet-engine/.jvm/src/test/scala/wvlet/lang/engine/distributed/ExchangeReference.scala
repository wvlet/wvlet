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

import scala.collection.mutable.ArrayBuffer

/**
  * Reference state machines for the parts of the exchange protocol of `design/distributed.md` that
  * have no shipping code yet; `ExchangeConformanceTest` replays the Lean model's traces against
  * them.
  */
object ExchangeReference:

  /**
    * A consumer stage over virtual buckets, re-planned by the coordinator. Each method returns
    * whether the operation was accepted.
    */
  class Stage(init: List[Int]):
    val assign: ArrayBuffer[Int]       = ArrayBuffer.from(init)
    val reads: ArrayBuffer[(Int, Int)] = ArrayBuffer.empty

    private def consumer(b: Int): Int    = assign.lift(b).getOrElse(0)
    private def started(b: Int): Boolean = reads.exists(_._1 == b)

    def read(b: Int): Boolean =
      val ok = b < assign.size
      if ok then
        reads += ((b, consumer(b)))
      ok

    def move(b: Int, c: Int): Boolean =
      val ok = b < assign.size && !started(b)
      if ok then
        assign(b) = c
      ok

    def replan(newAssign: List[Int]): Boolean =
      val ok = reads.isEmpty && newAssign.size == assign.size
      if ok then
        assign.clear()
        assign ++= newAssign
      ok

  end Stage

end ExchangeReference
