package wvlet.lang.cli

import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.test.UniTest

/** `wvlet` and its groups without a command print the same help as with `-h` */
class CommandHelpTest extends UniTest:

  private def run(args: Seq[String]): String = CliRuns.printed(
    WvletCli.execute(WvletCli.launcher, args.toArray)
  )

  test("should print the help of every group without a command") {
    val groups = CommandHelpTest.groupsOf(WvletCli.launcher)
    groups shouldContain Nil
    groups shouldContain Seq("job")
    groups.foreach { group =>
      val command = ("wvlet" +: group).mkString(" ")
      val help    = run(group)
      help shouldContain s"usage: ${command} ["
      help shouldBe run(group :+ "-h")
      help shouldBe run(group :+ "--help")
    }
  }

  test("should print the help after global options") {
    run(Seq("-l", "warn")) shouldBe run(Seq("-h"))
    run(Seq("-l", "warn", "job")) shouldBe run(Seq("job", "-h"))
  }

  test("should name the whole command in the help of a subcommand") {
    run(Seq("job", "list", "-h")) shouldContain "usage: wvlet job list ["
    run(Seq("run", "-h")) shouldContain "usage: wvlet run ["
  }

end CommandHelpTest

object CommandHelpTest:
  /** The paths of `wvlet` and its groups of commands */
  def groupsOf(launcher: Launcher, path: Seq[String] = Nil): Seq[Seq[String]] =
    val commands = CommandSpec.of(launcher, path).commands
    if commands.isEmpty then
      Nil
    else
      path +: commands.flatMap(c => groupsOf(launcher, path :+ c))
