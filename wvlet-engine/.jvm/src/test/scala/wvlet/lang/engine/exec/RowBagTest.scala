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
package wvlet.lang.engine.exec

import wvlet.uni.test.UniTest

class RowBagTest extends UniTest:
  private val rows = (0 until 100).map(i =>
    IndexedSeq[Any](
      i.toLong,
      if i % 7 == 0 then
        null
      else
        s"name#${i}"
      ,
      BigDecimal(i)
    )
  )

  private def bag(rs: Seq[IndexedSeq[Any]]): RowBag = RowBag(rs.iterator)

  test("should not depend on the order of rows or the width of integers") {
    bag(rows.reverse) shouldBe bag(rows)
    bag(rows.map(r => r.updated(0, r(0).asInstanceOf[Long].toInt))) shouldBe bag(rows)
  }

  for (what, other) <- Seq(
      "a missing row"              -> rows.tail,
      "a duplicate row"            -> (rows :+ rows.head),
      "a row in place of another"  -> (rows.head +: rows.init),
      "another integer"            -> rows.updated(5, rows(5).updated(0, 6L)),
      "another string"             -> rows.updated(5, rows(5).updated(1, "name#05")),
      "another decimal"            -> rows.updated(5, rows(5).updated(2, BigDecimal("5.0"))),
      "a NULL"                     -> rows.updated(5, rows(5).updated(1, null)),
      "the text of a NULL"         -> rows.updated(0, rows(0).updated(1, "null")),
      "values of two rows swapped" ->
        rows.updated(5, rows(5).updated(1, rows(6)(1))).updated(6, rows(6).updated(1, rows(5)(1))),
      "the columns of a row swapped" -> rows.updated(5, rows(5).reverse),
      "fewer columns"                -> rows.map(_.init)
    )
  do
    test(s"should notice ${what}") {
      (bag(other) == bag(rows)) shouldBe false
    }

end RowBagTest
