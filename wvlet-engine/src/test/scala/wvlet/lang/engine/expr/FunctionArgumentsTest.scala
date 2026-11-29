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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.Aggregates
import wvlet.lang.engine.exec.WindowCall
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Calls with a number of arguments that a function doesn't take are rejected, not cut */
class FunctionArgumentsTest extends UniTest:
  private val column = ColRef(0, PType.Str, "x")

  /** The error of a call of n arguments, if it is rejected for their number */
  private def countError(name: String, n: Int): Option[String] =
    try
      ScalarFunctions.lookup(name, Seq.fill(n)(column))
      None
    catch
      case e: WvletLangException if e.getMessage.contains("expects") =>
        Some(e.getMessage)
      case _: Exception =>
        // A later check of the arguments' types
        None

  // These read all of their arguments
  private val variadic = Set(
    "array_cat",
    "array_concat",
    "array_value",
    "coalesce",
    "concat",
    "concat_ws",
    "greatest",
    "hash",
    "ifnull",
    "least",
    "list_cat",
    "list_concat",
    "list_pack",
    "list_value",
    "printf",
    "||",
    "__wv_concat"
  )

  test("reject more arguments than a scalar function reads") {
    val accepted = ScalarFunctions.names.filter(n => countError(n, 12).isEmpty)
    (accepted -- variadic) shouldBe Set.empty
  }

  test("name the function and the counts it takes") {
    countError("acos", 2).getOrElse("") shouldContain "acos expects 1 argument, but got 2"
    countError("regexp_like", 3).getOrElse("") shouldContain "regexp_like expects 2 arguments"
    countError("substr", 1).getOrElse("") shouldContain "substr expects 2 or 3 arguments, but got 1"
    countError("greatest", 0).getOrElse("") shouldContain "at least 1 argument"
  }

  test("reject more than the optional arguments") {
    for (name, n) <- Seq(
        "ltrim"             -> 3,
        "rtrim"             -> 3,
        "trunc"             -> 3,
        "list_sort"         -> 4,
        "list_reverse_sort" -> 3,
        "list_slice"        -> 5,
        "array_length"      -> 3,
        "len"               -> 2,
        "sort_array"        -> 2
      )
    do
      (name, countError(name, n).isDefined) shouldBe (name, true)
  }

  test("count the arguments of aggregates and ranking functions") {
    for name <- Aggregates.aggregateNames ++ WindowCall.rankingFunctions do
      val e = intercept[WvletLangException] {
        WindowCall.checkArgCount(name, 4)
      }
      e.getMessage shouldContain s"${name} expects"
    WindowCall.checkArgCount("lag", 3)
    WindowCall.checkArgCount("count", 0)
  }

end FunctionArgumentsTest
