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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.LogWarehouse.ResolveUsing
import wvlet.uni.test.UniTest

class MergeResolverTest extends UniTest:
  test("should read a side, a text, or base64 content from each resolver line") {
    val out = MergeResolver.resolutions(
      Seq(
        """{"workspace":"docs","path":"a.md","using":"theirs"}""",
        "",
        """{"workspace":"s.docs","path":"b.md","text":"both\n"}""",
        """{"workspace":"docs","path":"c.png","base64":"AQID"}"""
      )
    )
    out.map(x => (x._1, x._2)) shouldBe Seq(("docs", "a.md"), ("s.docs", "b.md"), ("docs", "c.png"))
    out(0)._3 shouldBe ResolveUsing.Theirs
    out(1)._3 shouldMatch { case ResolveUsing.File(b) =>
      String(b, "UTF-8") shouldBe "both\n"
    }
    out(2)._3 shouldMatch { case ResolveUsing.File(b) =>
      b.toSeq shouldBe Seq[Byte](1, 2, 3)
    }
  }

  test("should refuse a line that isn't one resolution") {
    for line <- Seq(
        "not json",
        "[1]",
        """{"workspace":"docs","path":"a.md"}""",
        """{"workspace":"docs","path":"a.md","using":"mine"}""",
        """{"workspace":"docs","path":"a.md","using":"ours","text":"x"}""",
        """{"path":"a.md","using":"ours"}"""
      )
    do
      intercept[WvletLangException](MergeResolver.resolutions(Seq(line))).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
  }

end MergeResolverTest
