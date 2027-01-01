package wvlet.lang.native

import wvlet.uni.test.UniTest

class WvcMainTest extends UniTest:

  def captureOut(body: => Unit): String =
    val out = new java.io.ByteArrayOutputStream()
    Console.withOut(out) {
      body
    }
    debug(out)
    out.toString

  test("compile a query") {
    val out = captureOut {
      WvcMain.main(Array("compile", "select 1"))
    }
    out shouldContain "select 1"
  }

  test("use stdlib") {
    val out = captureOut {
      WvcMain.main(Array("compile", "select '1'.to_int"))
    }
    out shouldContain "cast('1' as bigint)"
  }

  test("load spec") {
    val out = captureOut {
      WvcMain.main(Array("compile", "-w", "spec/basic", "from person"))
    }
    out shouldContain "from 'spec/basic/person.json'"
  }

  test("compile a file with the arguments of the C library") {
    WvcMain.compileWvletQuery(Array("-w", "spec/basic", "-q", "from person")) shouldContain
      "spec/basic/person.json"
    Seq("-f", "--file").foreach { option =>
      WvcMain.compileWvletQuery(Array("-w", "spec/basic", option, "spec/basic/add-to-left.wv")) shouldContain
        "select"
    }
  }

end WvcMainTest
