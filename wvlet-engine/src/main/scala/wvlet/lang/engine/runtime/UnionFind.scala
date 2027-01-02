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
package wvlet.lang.engine.runtime

import scala.collection.mutable

/** Classes of numbers that are equal to each other, each named by one of its members */
private[runtime] final class UnionFind:
  private val parent = mutable.Map.empty[Int, Int]

  /** The name of the class of `i`, a class of its own unless [[union]] joined it to another */
  def find(i: Int): Int =
    val p = parent.getOrElse(i, i)
    if p == i then
      i
    else
      val root = find(p)
      parent(i) = root
      root

  /** Join the class of `a` to that of `b`, which keeps its name */
  def union(a: Int, b: Int): Unit = parent(find(a)) = find(b)

end UnionFind
