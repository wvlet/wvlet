package wvlet.lang.engine.expr

import wvlet.uni.test.UniTest

class LikeMatcherTest extends UniTest:
  private def like(s: String, pattern: String, escape: Option[Char] = None): Boolean =
    LikeMatcher.compile(pattern, caseInsensitive = false, escape)(s)

  test("should match characters past 16 bits next to a wildcard for one character") {
    like("a😀", "_😀") shouldBe true
    like("😀a", "_a") shouldBe true
    like("😀😀", "😀_") shouldBe true
    like("a😁", "_😀") shouldBe false
    like("a%😀", "_!%😀", Some('!')) shouldBe true
    LikeMatcher.compile("A_😀", caseInsensitive = true, None)("ab😀") shouldBe true
  }

  test("should read the special characters of regular expressions as text") {
    val special = "\\.+*?()|[]{}^$-#& \\Q\\E\n"
    like(s"x${special}", s"_${special}") shouldBe true
    special
      .filter { c =>
        !like(s"x${c}", s"_${c}") || like(s"x${c}", s"_y")
      }
      .shouldBe("")
    like("xab", "_.b") shouldBe false
  }

end LikeMatcherTest
