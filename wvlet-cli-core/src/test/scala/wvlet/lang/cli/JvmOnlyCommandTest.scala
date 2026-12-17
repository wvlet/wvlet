package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

/**
  * The npm and Native `wvlet` name the JVM CLI for its commands (`server`, `flow`,
  * `catalog import`, `catalog diff`) and for what `install` installs
  */
class JvmOnlyCommandTest extends UniTest:

  test("should name the JVM CLI for server and flow") {
    WvletCli
      .jvmOnlyCommands
      .foreach { cmd =>
        val e = intercept[WvletLangException] {
          WvletCli.rejectJvmOnlyCommand(Array(cmd, "--help"))
        }
        e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
        e.getMessage shouldContain s"wvlet ${cmd} is in the JVM CLI"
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
    WvletCli.commandName(Array("-l", "debug", "--debug", "server")) shouldBe Some("server")
    WvletCli.commandName(Array("-L", "wvlet.*=debug", "flow", "run")) shouldBe Some("flow")
    WvletCli.commandName(Array("--version")) shouldBe None
  }

  test("should accept shared commands, including a query text that names a JVM command") {
    WvletCli.rejectJvmOnlyCommand(Array("run", "server"))
    WvletCli.rejectJvmOnlyCommand(Array("compile", "-f", "flow.wv"))
    WvletCli.rejectJvmOnlyCommand(Array.empty)
  }

end JvmOnlyCommandTest
