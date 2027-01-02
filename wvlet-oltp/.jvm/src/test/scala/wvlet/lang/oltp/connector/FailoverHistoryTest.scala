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
package wvlet.lang.oltp.connector

import wvlet.uni.test.UniTest

import FailoverHistory.*

class FailoverHistoryTest extends UniTest:
  private def txn(id: String, at: Long, outcome: Outcome, writes: Long*)(
      reads: (Long, String)*
  ): Txn = Txn(id, reads.toMap, writes.toSet, at, at + 1, outcome)

  private def ok(v: Long) = Outcome.Committed(v)

  private val a     = txn("a", 0, ok(1), 1)(1L -> "")
  private val b     = txn("b", 10, ok(2), 1)(1L -> "a", 2L -> "")
  private val c     = txn("c", 20, ok(3), 2)(2L -> "")
  private val audit = txn("audit", 30, ok(3))(1L -> "b", 2L -> "c")
  private val txns  = Seq(a, b, c, audit)
  private val kept  = Set("a", "b", "c")
  private val last  = Map(1L -> "b", 2L -> "c")
  private def check(
      txns: Seq[Txn] = txns,
      kept: Set[String] = kept,
      last: Map[Long, String] = last
  ): String = problems(txns, kept, last, clockMillis = 2).mkString("; ")

  test("should accept a history that ran one after the other") {
    check() shouldBe ""
    // A commit whose result is unknown may be there or not
    val u = txn("u", 25, Outcome.Unknown, 1)(1L -> "b")
    check(txns :+ u) shouldBe ""
    check(Seq(a, b, c, u), kept + "u", last + (1L -> "u")) shouldBe ""
    check(txns :+ txn("r", 5, Outcome.Refused, 1)(1L -> "")) shouldBe ""
  }

  test("should find what breaks a history") {
    check(kept = kept - "c", last = last - 2L) shouldContain "c was acknowledged at 3, but is lost"
    check(txns :+ txn("r", 25, Outcome.Refused, 3)(3L -> ""), kept + "r") shouldContain
      "r was refused, but is in the store"
    // Both replaced the same value
    check(txns :+ txn("d", 25, ok(4), 1)(1L -> "a"), kept + "d") shouldContain "both replaced"
    check(last = last + (1L -> "a")) shouldContain "last written by a"
    check(last = last - 2L) shouldBe "Key 2 is missing, but c wrote it"
    // A read of a commit that then was lost
    check(txns :+ txn("s", 40, ok(3))(1L -> "x")) shouldContain "isn't in the store"
    check(txns :+ txn("d", 25, ok(3), 3)(3L -> ""), kept + "d") shouldContain "the same version"
    check(txns :+ txn("s", 40, ok(2))(1L -> "b", 2L -> "")) shouldContain "read version 2 after 3"
  }

  test("should find write skew, and a snapshot of two versions") {
    // Each read what the other wrote before that
    val d = txn("d", 25, ok(4), 3)(3L -> "", 4L -> "")
    val e = txn("e", 25, ok(5), 4)(3L -> "", 4L -> "")
    check(txns ++ Seq(d, e), kept ++ Set("d", "e"), last ++ Map(3L -> "d", 4L -> "e")) shouldContain
      "No serial order"
    check(txns.init :+ txn("s", 21, ok(3))(1L -> "a", 2L -> "c")) shouldContain "No serial order"
  }

end FailoverHistoryTest
