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
    error("catalgo") shouldContain "Did you mean `wvlet catalog`?"
  }

  test("should name the closest subcommand") {
    error("import", "dbtt", "shop") shouldContain
      "Unknown command: wvlet import dbtt. Did you mean `wvlet import dbt`?"
  }

  test("should name the group when its own name is repeated") {
    error("import", "import", "dbt") shouldContain "Unknown command: wvlet import import."
  }

  test("should suggest nothing when no command is close") {
    // Two edits from `flow`
    UnknownCommand.closest("frob", Seq("flow", "run")) shouldBe None
    val message = error("frobnicate")
    message shouldNotContain "Did you mean"
    message shouldContain "`wvlet --help` lists the commands"
  }

end UnknownCommandTest
