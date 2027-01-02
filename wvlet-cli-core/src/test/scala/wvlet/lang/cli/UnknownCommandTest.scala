package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class UnknownCommandTest extends UniTest:
  private def error(args: String*): String =
    val e = intercept[WvletLangException](WvletCli.execute(WvletCli.launcher, args.toArray))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage

  test("should name the closest command") {
    error("biuld") shouldContain "Unknown command: wvlet biuld. Did you mean `wvlet build`?"
    error("-l", "debug", "inti", "shop") shouldContain "Did you mean `wvlet init`?"
    error("stroe") shouldContain "Did you mean `wvlet store`?"
  }

  test("should name a command of another group before a similar one of this group") {
    // `login` is two edits from `plugin`
    error("login") shouldContain "Did you mean `wvlet server login`?"
    error("changes") shouldContain "Did you mean `wvlet store changes`?"
    error("version") shouldContain "Did you mean `wvlet --version`?"
  }

  test("should fail for an unknown command also with -h") {
    error("biuld", "-h") shouldContain "Did you mean `wvlet build`?"
    error("server", "nosuch", "--help") shouldContain "Unknown command: wvlet server nosuch."
  }

  test("should name the closest subcommand") {
    error("model", "extrac", "queries") shouldContain
      "Unknown command: wvlet model extrac. Did you mean `wvlet model extract`?"
  }

  test("should name the group when its own name is repeated") {
    error("model", "model", "extract") shouldContain "Unknown command: wvlet model model."
  }

  test("should suggest nothing when no command is close") {
    // Two edits from `flow`
    UnknownCommand.closest("frob", Seq("flow", "run")) shouldBe None
    val message = error("frobnicate")
    message shouldNotContain "Did you mean"
    message shouldContain "`wvlet --help` lists the commands"
  }

end UnknownCommandTest
