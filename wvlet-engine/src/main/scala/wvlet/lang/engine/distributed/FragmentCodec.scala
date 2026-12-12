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

import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.runtime.RuntimePlan

/**
  * A [[RuntimePlan]] as bytes that another process of the same build decodes into a plan that runs
  * the same: functions are re-made from their [[wvlet.lang.engine.expr.FnRef]]s, sources re-opened
  * from their [[wvlet.lang.engine.catalog.SourceDescriptor]]s, and constants and rows read back
  * with their types. What can't leave its process (an in-memory table, a shared CTE, a lambda bound
  * on first use) is a reference into [[LocalObjects]], which a fragment for another process rejects
  */
object FragmentCodec:
  /** The bytes every fragment starts with */
  val Magic: Int = 0x57564652 // "WVFR"

  /** The codec version; a decoder rejects another one */
  val Version: Int = 3

  /** The bytes of `plan`, with objects that stay in this process put into `locals` */
  def encode(plan: RuntimePlan, locals: LocalObjects = LocalObjects.none): Array[Byte] =
    val w = FragmentWriter(locals)
    w.header()
    w.plan(plan)
    w.result

  /**
    * The plan of bytes written by [[encode]], with references into `locals`, and its Parquet
    * sources from `parquet`
    */
  def decode(
      bytes: Array[Byte],
      locals: LocalObjects = LocalObjects.none,
      parquet: SourceDescriptor.Parquet => TableSource = SourceDescriptor.openParquet
  ): RuntimePlan =
    val r = FragmentReader(bytes, locals, parquet)
    r.header()
    r.plan()

end FragmentCodec
