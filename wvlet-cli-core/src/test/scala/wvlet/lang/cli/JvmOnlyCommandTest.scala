package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

/**
  * The npm and Native `wvlet` name the JVM CLI for its commands, and for what `install` installs
  */
class JvmOnlyCommandTest extends UniTest:

  test("should name the JVM CLI for its commands") {
    WvletCli
      .jvmOnlyCommands
      .foreach { cmd =>
        val e = intercept[WvletLangException] {
          WvletCli.rejectJvmOnlyCommand((cmd :+ "--help").toArray)
        }
        e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
        e.getMessage shouldContain s"wvlet ${cmd.mkString(" ")} is in the JVM CLI"
        e.getMessage shouldContain "wvlet.org/wvlet/docs/usage/install#homebrew-recommended"
      }
  }

  test("should name the JVM CLI for catalog import and diff, but run catalog compact-catalog") {
    Seq("import", "diff").foreach { sub =>
      val e = intercept[WvletLangException] {
        WvletCli.rejectJvmOnlyCommand(Array("-l", "debug", "catalog", sub, "--profile", "p"))
      }
      e.getMessage shouldContain s"wvlet catalog ${sub} is in the JVM CLI"
    }
    WvletCli.rejectJvmOnlyCommand(Array("catalog", "compact-catalog", "./db"))
    WvletCli.rejectJvmOnlyCommand(Array("catalog"))
  }

  test("should find the command after global options") {
    def path(args: String*): Seq[String] = CommandTree.resolve(WvletCli.launcher, args)._1
    path("-l", "debug", "--debug", "server", "job", "list") shouldBe Seq("server", "job", "list")
    path("-L", "wvlet.*=debug", "flow", "run") shouldBe Seq("flow", "run")
    path("server", "jbo") shouldBe Seq("server")
    path("--version") shouldBe Nil
  }

  test("should accept shared commands, including a query text that names a JVM command") {
    WvletCli.rejectJvmOnlyCommand(Array("run", "server", "start"))
    WvletCli.rejectJvmOnlyCommand(Array("compile", "-f", "flow.wv"))
    WvletCli.rejectJvmOnlyCommand(Array.empty)
  }

end JvmOnlyCommandTest
