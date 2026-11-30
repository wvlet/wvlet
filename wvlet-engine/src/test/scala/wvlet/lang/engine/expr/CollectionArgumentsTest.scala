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
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Arguments of list and map functions that are not a list or a map */
class CollectionArgumentsTest extends UniTest:

  private def call(name: String, args: (Any, PType)*): Any = ScalarFunctions
    .lookup(name, args.map(Const(_, _)))
    .get
    .eval(Batch.ofRows(1))
    .get(0)

  private val str  = ("a", PType.Str)
  private val list = (List("a"), PType.AnyT)

  private def failure(name: String, args: (Any, PType)*): String =
    val e = intercept[WvletLangException](call(name, args*))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage

  test("should report a string given as a list") {
    Seq(
      "list_contains"     -> Seq(str, str),
      "list_position"     -> Seq(str, str),
      "array_to_string"   -> Seq(str, str),
      "list_reverse"      -> Seq(str),
      "list_distinct"     -> Seq(str),
      "list_sort"         -> Seq(str),
      "list_reverse_sort" -> Seq(str),
      "list_concat"       -> Seq(list, str),
      "list_slice"        -> Seq(str, (1L, PType.Int64), (2L, PType.Int64)),
      "map"               -> Seq(list, str)
    ).foreach { (name, args) =>
      failure(name, args*) shouldContain s"${name} needs a list, but got a value of type string"
    }
  }

  test("should report another type given as a map") {
    Seq("map_keys" -> Seq(str), "map_values" -> Seq(str), "map_contains" -> Seq(str, str)).foreach {
      (name, args) =>
        failure(name, args*) shouldContain s"${name} needs a map, but got a value of type string"
    }
    failure("map_keys", list) shouldContain "but got a value of type list"
  }

  test("should name the type of a value that is typed at run time") {
    failure("list_reverse", ("a", PType.AnyT)) shouldContain "type string"
    failure("list_reverse", (Map("a" -> 1L), PType.AnyT)) shouldContain "type map"
  }

  test("should keep lists and NULL") {
    call("list_concat", list, (null, PType.AnyT), list) shouldBe List("a", "a")
    call("list_reverse", (null, PType.AnyT)) shouldBe null
  }

end CollectionArgumentsTest
