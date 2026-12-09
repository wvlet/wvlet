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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.vector.*

/** How a consumer stage reads a producer stage's output */
enum ExchangeMode:
  /** Rows by key hash: consumer task j of T reads the buckets b with b % T == j */
  case Hash

  /**
    * Every row to every consumer task (a broadcast join's build side). A consumer may read a hashed
    * producer this way: every task reads every bucket
    */
  case Broadcast

  /** Every row to consumer task 0, from every bucket; the other tasks read none */
  case Gather

  /** The buckets that task `task` of `tasks` reads from a producer of `buckets` buckets */
  def buckets(task: Int, tasks: Int, buckets: Int): IndexedSeq[Int] =
    this match
      case Hash =>
        (0 until buckets).filter(_ % tasks == task)
      case Broadcast =>
        0 until buckets
      case Gather =>
        if task == 0 then
          0 until buckets
        else
          IndexedSeq.empty

end ExchangeMode

/**
  * The leaf of a stage fragment where it reads producer `stage` by `mode`: a placeholder that a
  * worker replaces with an [[ExchangeSource]] over the task's buckets ([[TaskBinder]]). Its columns
  * have unique names, as scans select columns by name
  */
final class ExchangeInput(val stage: Int, val mode: ExchangeMode, val schema: Schema)
    extends TableSource:
  def name: String = s"exchange[${stage}:${mode.toString.toLowerCase}]"

  def scan(spec: ScanSpec): Iterator[Batch] =
    throw StatusCode
      .UNEXPECTED_STATE
      .newException(s"${name} is read before a worker bound it to its task's buckets")

  override def descriptor: Option[SourceDescriptor] = Some(
    SourceDescriptor.Exchange(stage, mode.toString, schema.names, schema.types)
  )

  override def key: Any = (classOf[ExchangeInput], stage)

end ExchangeInput

object ExchangeInput:
  /** The input of producer `stage` by `mode`, whose columns are named c0, c1, ... */
  def apply(stage: Int, mode: ExchangeMode, types: IndexedSeq[PType]): ExchangeInput =
    new ExchangeInput(stage, mode, Schema(types.indices.map(i => Field(s"c${i}", types(i)))))

  def of(d: SourceDescriptor.Exchange): ExchangeInput =
    new ExchangeInput(
      d.stage,
      ExchangeMode
        .values
        .find(_.toString == d.mode)
        .getOrElse(
          throw StatusCode.UNEXPECTED_STATE.newException(s"Unknown exchange mode: ${d.mode}")
        ),
      Schema(d.names.indices.map(i => Field(d.names(i), d.types(i))))
    )

end ExchangeInput
