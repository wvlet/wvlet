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
package wvlet.lang.engine.exec

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.Batch
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * Computes a plan on another device when first read ([[offload]]). If the device fails at run time
  * (e.g. out of memory), the plan's CPU operators run instead.
  *
  * @param cpu
  *   The plan's CPU operators, as the accelerator was given them
  * @param readsSharedResults
  *   Whether the CPU operators read a shared CTE. They are then made now, while planning, as a
  *   shared CTE needs to know all of its readers before it is computed
  */
abstract class OffloadedOp(cpu: () => Operator, readsSharedResults: Boolean)
    extends Operator
    with LogSupport:
  private val lowered: Option[Operator]              = Option.when(readsSharedResults)(cpu())
  private var physical: (() => Operator) => Operator = _.apply()
  private lazy val cpuPlan: Operator                 = physical(() => lowered.getOrElse(cpu()))
  private var batches: Iterator[Batch]               = null
  private[engine] var fallback: Operator             = null

  /** The rows of the plan, computed on the device */
  protected def offload(): Iterator[Batch]

  /** Called when the device failed and the CPU operators take over */
  protected def onFallback(): Unit = ()

  /** Set how the planner finishes the CPU operators before they run: its physical passes */
  private[engine] def withPhysical(f: (() => Operator) => Operator): Unit = physical = f

  override def alternatives: Seq[Operator] = lowered.map(_ => cpuPlan).toSeq

  protected def nextBatch(): Batch =
    if batches == null && fallback == null then
      try
        batches = offload()
      catch
        case e: WvletLangException if e.statusCode == StatusCode.QUERY_CANCELLED =>
          throw e
        case e: Throwable if NonFatal(e) || e.isInstanceOf[OutOfMemoryError] =>
          warn(s"${name} execution failed, running on the CPU instead: ${e.getMessage}")
          onFallback()
          fallback = cpuPlan
    if fallback != null then
      fallback.next()
    else if batches.hasNext then
      batches.next()
    else
      null

  override def close(): Unit =
    if fallback != null then
      fallback.close()

end OffloadedOp
