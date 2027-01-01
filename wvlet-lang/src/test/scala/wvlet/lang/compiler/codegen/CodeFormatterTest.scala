package wvlet.lang.compiler.codegen

import wvlet.uni.test.UniTest

class CodeFormatterTest extends UniTest:
  import CodeFormatter.*
  test("format doc") {
    val doc = text("hello") + newline + text("world")
    CodeFormatter().format(doc) shouldBe "hello\nworld"
  }
