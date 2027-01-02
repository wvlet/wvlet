package wvlet.lang.api.v1.io

import wvlet.uni.test.UniTest

class FileEntryTest extends UniTest:

  test("should accept only paths that stay in the folder") {
    Seq("", ".", "a", "a/b.wv", "./a", "a/../b", "a/b/../../c", "a//b").foreach { p =>
      FileEntry.isSafeRelativePath(p) shouldBe true
    }
    Seq("..", "../a", "a/../../b", "./..", "./../a", "a/./../../b", "a//../../b").foreach { p =>
      FileEntry.isSafeRelativePath(p) shouldBe false
    }
  }

  test("should know the folder of a file") {
    def parentOf(name: String, path: String): String =
      FileEntry(name, path, exists = true, isDirectory = false, 0, 0).parentPath
    parentOf("c.wv", "a/b/c.wv") shouldBe "a/b"
    parentOf("a.wv", "a.wv") shouldBe ""
    parentOf("", "") shouldBe ""
  }
