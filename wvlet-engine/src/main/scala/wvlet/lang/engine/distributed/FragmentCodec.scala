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
import wvlet.lang.engine.runtime.RuntimePlan

import scala.collection.mutable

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
  val Version: Int = 1

  /** The bytes of `plan`, with objects that stay in this process put into `locals` */
  def encode(plan: RuntimePlan, locals: LocalObjects = LocalObjects.none): Array[Byte] =
    val w = FragmentWriter(locals)
    w.header()
    w.plan(plan)
    w.result

  /** The plan of bytes written by [[encode]], with references into `locals` */
  def decode(bytes: Array[Byte], locals: LocalObjects = LocalObjects.none): RuntimePlan =
    val r = FragmentReader(bytes, locals)
    r.header()
    r.plan()

end FragmentCodec

/**
  * Objects a fragment refers to without holding them, as they can't leave their process: a fragment
  * decoded in that process reads them back
  */
trait LocalObjects:
  /** The reference to `o`, an object of kind `kind` */
  def put(kind: String, o: Any): Int

  /** The object of reference `id` */
  def get(id: Int): Any

object LocalObjects:
  /** No local objects: encoding a fragment that needs one fails */
  val none: LocalObjects =
    new LocalObjects:
      def put(kind: String, o: Any): Int =
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"A plan fragment can't send ${kind} to another process")

      def get(id: Int): Any =
        throw StatusCode.UNEXPECTED_STATE.newException(s"No local object ${id}")

  /** A table of the objects of one process, which records their kinds */
  def table(): LocalTable = LocalTable()

end LocalObjects

/** Local objects held in a table, with the kinds put so far */
class LocalTable extends LocalObjects:
  private val objects = mutable.ArrayBuffer.empty[Any]
  private val names   = mutable.Set.empty[String]

  def put(kind: String, o: Any): Int = synchronized {
    names += kind
    objects += o
    objects.size - 1
  }

  def get(id: Int): Any = synchronized(objects(id))

  /** The kinds of the objects put so far */
  def kinds: Set[String] = synchronized(names.toSet)

end LocalTable
