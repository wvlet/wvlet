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

import scala.collection.mutable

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
