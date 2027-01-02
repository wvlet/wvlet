package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class UnknownOptionTest extends UniTest:
  private def error(args: String*): String =
    val e = intercept[WvletLangException](CliRuns.checkOnly(args))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage

  private def accept(args: String*): Unit = CliRuns.checkOnly(args)

  test("should reject a mistyped option before the command runs") {
    val e = intercept[WvletLangException] {
      WvletCli.execute(WvletCli.launcher, Array("build", "--dry-rn", "-w", "target/no-such-folder"))
    }
    e.getMessage shouldContain "Unknown option: wvlet build --dry-rn. Did you mean `--dry-run`?"
  }

  test("should reject an unknown option of wvlet, a group, and a subcommand") {
    error("--no-such", "build") shouldContain "Unknown option: wvlet --no-such."
    error("store", "--no-such") shouldContain "Unknown option: wvlet store --no-such."
    error("-l", "debug", "flow", "run", "f", "--no-such") shouldContain
      "Unknown option: wvlet flow run --no-such."
  }

  test("should not print the value of an unknown option") {
    error("run", "--pasword=s3cret", "from t") shouldNotContain "s3cret"
  }

  test("should point from --profile to --aws-profile") {
    error("store", "changes", "s3://b/db", "t", "--from", "1", "--profile", "x") shouldContain
      "Did you mean `--aws-profile`?"
    error("workspace", "rm", "s3://b/db", "docs", "a.md", "--profile", "x") shouldContain
      "Did you mean `--aws-profile`?"
  }

  test("should reject an argument that a command doesn't take") {
    error("build", "stg_orders") shouldContain "Unexpected argument of wvlet build: stg_orders"
  }

  test("should name the option whose value is missing or not a number") {
    error("run", "from t", "-p") shouldContain
      "Option -p requires a value. `wvlet run --help` lists the options"
    error("server", "queue", "show", "--profile", "-h") shouldContain
      "Option --profile requires a value. `wvlet server queue show --help` lists the options"
    error("server", "job", "list", "--limit", "ten") shouldContain
      "--limit must be a whole number, but is ten"
    accept("server", "job", "list", "--limit", "10")
  }

  test("should accept valid command lines") {
    accept()
    accept("--version")
    accept("build", "--help")
    accept("build", "--no-such", "--help")
    accept("run", "--", "from t")
    accept("-l", "debug", "run", "-p", "prod", "--format=csv", "from t")
    accept("-L", "wvlet=debug", "build", "-s", "a+", "--var", "x=1", "--var", "y=2")
    accept("flow", "list", "-p", "prod")
    accept("workspace", "rm", "db", "docs", "a.md", "b.md", "-m", "clean up")
    accept("server", "job", "submit", "--label", "a=b", "--label", "c=d", "-f", "make test")
    accept("skill", "install", "--agent", "claude", "--global")
  }

  test("should leave an unknown command to its own error") {
    accept("biuld", "--dry-run")
  }

end UnknownOptionTest
