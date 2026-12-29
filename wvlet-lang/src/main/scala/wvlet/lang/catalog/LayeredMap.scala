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
package wvlet.lang.catalog

import scala.collection.mutable

/**
  * A map over `shared` that keeps the entries of some keys to itself: those that `isOwn` picks are
  * read and written here only, whatever `shared` holds for them, and all others in `shared`. Which
  * keys are its own may change over time ([[dropOwn]] forgets those of keys that no longer are)
  */
class LayeredMap[V](val shared: mutable.Map[String, V], isOwn: String => Boolean)
    extends mutable.AbstractMap[String, V]:
  private val own = mutable.LinkedHashMap.empty[String, V]

  private def layerOf(key: String): mutable.Map[String, V] =
    if isOwn(key) then
      own
    else
      shared

  override def get(key: String): Option[V] = layerOf(key).get(key)

  override def addOne(entry: (String, V)): this.type =
    layerOf(entry._1).addOne(entry)
    this

  override def subtractOne(key: String): this.type =
    layerOf(key).subtractOne(key)
    this

  override def iterator: Iterator[(String, V)] =
    shared.iterator.filterNot((k, _) => isOwn(k)) ++ own.iterator.filter((k, _) => isOwn(k))

  /** Forgets the own entries whose key `p` picks */
  def dropOwn(p: String => Boolean): Unit = own.filterInPlace((k, _) => !p(k))

end LayeredMap

object LayeredMap:
  /** What to lock while using `map`: the same object for a map and every one layered over it */
  def lockOf(map: mutable.Map[?, ?]): AnyRef =
    map match
      case l: LayeredMap[?] =>
        lockOf(l.shared)
      case m =>
        m

  /** Forgets the entries of `map` that are its own and that `p` picks; none if it has no layer */
  def dropOwn[V](map: mutable.Map[String, V])(p: String => Boolean): Unit =
    map match
      case l: LayeredMap[V @unchecked] =>
        l.dropOwn(p)
      case _ =>
