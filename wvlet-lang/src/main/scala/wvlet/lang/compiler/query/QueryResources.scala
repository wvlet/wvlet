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
package wvlet.lang.compiler.query

import wvlet.lang.api.v1.query.ResourceUsage

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
  * Adds up what the in-process engine uses for one query, from all threads that work for it. A part
  * that can't tell a number makes the number unknown
  *
  * @param meter
  *   told of the input as it is added
  */
final class QueryResources(val meter: InputMeter = InputMeter.none):
  import QueryResources.*

  private val cpu     = Total()
  private val rows    = Total()
  private val bytes   = Total()
  private val spilled = Total()
  private val peak    = Total()

  private val working = AtomicInteger()

  /** A thread starts to work for the query, until its [[endWork]] */
  def startWork(): Unit = working.incrementAndGet()

  /**
    * A thread stopped working, after it used `nanos` of CPU time; None if the platform can't tell
    */
  def endWork(nanos: Option[Long]): Unit =
    addCpu(nanos)
    working.decrementAndGet()

  /** Whether threads still work for the query, so that its CPU time isn't complete */
  def isWorking: Boolean = working.get() > 0

  /** A thread worked `nanos` of CPU time for the query; None if the platform can't tell */
  def addCpu(nanos: Option[Long]): Unit = cpu.add(nanos)

  /** A scan reads `rows` rows of `bytes` bytes */
  def addInput(rows: Option[Long], bytes: Option[Long]): Unit =
    addTotals(rows, bytes)
    bytes.foreach(meter.read)

  private def addTotals(rows: Option[Long], bytes: Option[Long]): Unit =
    this.rows.add(rows)
    this.bytes.add(bytes)

  /** A statement or task ended that spilled `spilledBytes` and held at most `peakBytes` */
  def addMemory(spilledBytes: Option[Long], peakBytes: Option[Long]): Unit =
    spilled.add(spilledBytes)
    peak.raise(peakBytes)

  /** Add what another process, or another part of the query, used */
  def add(u: ResourceUsage): Unit =
    addMetered(u)
    u.inputBytes.foreach(meter.read)

  /** [[add]], for a part whose input the meter was told of while it ran */
  def addMetered(u: ResourceUsage): Unit =
    addCpu(u.cpuNanos)
    addTotals(u.inputRows, u.inputBytes)
    addMemory(u.spilledBytes, u.peakMemoryBytes)

  /**
    * The totals so far, without the CPU time while [[isWorking]]. A query that read no table has an
    * input of 0
    */
  def usage: ResourceUsage = ResourceUsage(
    cpuNanos = cpu.get.filter(_ > 0 && !isWorking),
    inputRows = rows.get,
    inputBytes = bytes.get,
    spilledBytes = spilled.get,
    peakMemoryBytes = peak.get
  )

end QueryResources

object QueryResources:
  private final class Total:
    private val sum       = AtomicLong()
    private val isUnknown = AtomicBoolean()

    def add(n: Option[Long]): Unit =
      n match
        case Some(x) =>
          sum.addAndGet(x)
        case None =>
          isUnknown.set(true)

    def raise(n: Option[Long]): Unit =
      n match
        case Some(x) =>
          sum.accumulateAndGet(x, math.max(_, _))
        case None =>
          isUnknown.set(true)

    def get: Option[Long] = Option.when(!isUnknown.get())(sum.get())
