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
package wvlet.lang.oltp

import wvlet.uni.test.UniTest

import scala.util.Random

class ResolverTest extends UniTest:
  private def k(i: Int): Bytes = Bytes(f"${i}%03d")

  test("should reject only more transactions when its memory is limited") {
    Seq(1, 3).foreach { resolvers =>
      val rng     = Random(resolvers)
      val limited = Resolver.evenSplits(resolvers, None, maxBytes = Some(5000))
      val full    = Resolver.evenSplits(resolvers, None)
      var version = 0L
      // The newest read version that the limited one found too old
      var tooOld = -1L
      var agreed = 0
      for _ <- 0 until 3000 do
        val req = CommitRequest(
          Isolation.SSI,
          (version - rng.nextInt(60)).max(0),
          IndexedSeq(k(rng.nextInt(200))),
          IndexedSeq.empty,
          (0 to rng.nextInt(3)).map(_ => Write(k(rng.nextInt(200)), None))
        )
        val a = limited.check(req, version + 1)
        if a.exists(_.contains("keep writes")) then
          tooOld = tooOld.max(req.readVersion)
        else
          // What the limited resolver decides from its writes, the full one decides alike
          full.check(req, version + 1).isEmpty shouldBe a.isEmpty
          agreed += 1
        if a.isEmpty then
          version += 1
        (limited.usedBytes <= 5000) shouldBe true
      (tooOld > 0) shouldBe true
      debug(s"${agreed} decided alike, ${version} committed")
      (agreed > 500) shouldBe true
      (full.usedBytes == 0) shouldBe true
    }
  }

end ResolverTest
