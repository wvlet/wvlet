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
package wvlet.lang.engine.expr

import wvlet.lang.api.StatusCode

/**
  * The numbers of arguments a function takes. Every function the engine binds declares them and
  * reads all of them, so that a call with an argument it doesn't implement fails
  */
case class ArgCount(counts: Seq[Int], orMore: Boolean):
  def accepts(n: Int): Boolean = counts.contains(n) || orMore && n > counts.last

  /** Fail unless the function takes n arguments */
  def check(name: String, n: Int): Unit =
    if !accepts(n) then
      val expected =
        if orMore then
          s"at least ${counts.last}"
        else
          counts.mkString(" or ")
      val noun =
        if counts.last == 1 then
          "argument"
        else
          "arguments"
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${name} expects ${expected} ${noun}, but got ${n}")

object ArgCount:
  def exactly(counts: Int*): ArgCount = ArgCount(counts, orMore = false)
  def atLeast(n: Int): ArgCount       = ArgCount(Seq(n), orMore = true)
