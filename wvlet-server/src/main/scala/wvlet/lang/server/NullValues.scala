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
package wvlet.lang.server

/**
  * Finds the null that uni's codec leaves in a decoded parameter. The codec refuses a null field,
  * but keeps one in place of a parameter or inside a list or a map
  */
private[server] object NullValues:

  /** The place of the first null in the value, such as `request.states[0]` */
  def find(name: String, value: Any): Option[String] =
    def firstOf(places: Iterator[(String, Any)]): Option[String] = places
      .flatMap((n, v) => find(n, v))
      .nextOption()

    value match
      case null =>
        Some(name)
      case m: Map[?, ?] =>
        firstOf(m.iterator.map((k, v) => s"${name}.${k}" -> v))
      case s: Iterable[?] =>
        firstOf(s.iterator.zipWithIndex.map((v, i) => s"${name}[${i}]" -> v))
      case Some(v) =>
        find(name, v)
      case p: Product =>
        firstOf(p.productElementNames.map(n => s"${name}.${n}").zip(p.productIterator))
      case _ =>
        None

end NullValues
