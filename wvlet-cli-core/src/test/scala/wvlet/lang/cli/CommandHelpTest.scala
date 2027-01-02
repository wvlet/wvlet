package wvlet.lang.cli

import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.test.UniTest

/** `wvlet` and its groups without a command print the same help as with `-h` */
class CommandHelpTest extends UniTest:

  private def run(args: Seq[String]): String = CliRuns.printed(
    WvletCli.execute(WvletCli.launcher, args.toArray)
  )

  test("should print the help of every group without a command") {
    val groups =
      Nil +:
        CommandTree
          .paths(WvletCli.launcher)
          .filter(CommandSpec.of(WvletCli.launcher, _).commands.nonEmpty)
    groups shouldContain Nil
    groups shouldContain Seq("server", "job")
    groups.foreach { group =>
      val command = ("wvlet" +: group).mkString(" ")
      val help    = run(group)
      help shouldContain s"usage: ${command} ["
      help shouldBe run(group :+ "-h")
      help shouldBe run(group :+ "--help")
    }
  }

  test("should list every command under one heading") {
    CommandHelpTest.problemsOf(WvletCli.launcher) shouldBe Nil
  }

  test("should show the headings, and the commands that the distribution adds") {
    val help = CliRuns.printed(
      WvletCli.execute(WvletCli.launcher, Array("-h"), Seq("upgrade" -> "Upgrade wvlet"))
    )
    Seq("Query", "Project", "Data", "Server", "Setup")
      .map(h => help.indexOf(s"[${h}]"))
      .sliding(2)
      .forall(p => 0 < p(0) && p(0) < p(1)) shouldBe true
    help shouldContain "Upgrade wvlet"
    run(Seq("workspace")) shouldContain "[Merges]"
  }

  test("should print the help after global options") {
    run(Seq("-l", "warn")) shouldBe run(Seq("-h"))
    run(Seq("-l", "warn", "server", "job")) shouldBe run(Seq("server", "job", "-h"))
  }

  test("should print the help of the group that -h follows") {
    run(Seq("-h", "server")) shouldBe run(Nil)
    run(Seq("server", "-h", "job")) shouldBe run(Seq("server"))
  }

  test("should name the whole command in the help of a subcommand") {
    run(Seq("server", "job", "list", "-h")) shouldContain "usage: wvlet server job list ["
    run(Seq("run", "-h")) shouldContain "usage: wvlet run ["
  }

end CommandHelpTest

object CommandHelpTest:
  /** Commands that the help would leave out or show twice */
  def problemsOf(launcher: Launcher): Seq[String] =
    for
      path <- Nil +: CommandTree.paths(launcher)
      headings = CommandHeadings.of(path).flatMap(_._2)
      if headings.nonEmpty
      command <- CommandSpec.of(launcher, path).commands
      n = headings.count(_ == command)
      if n != 1
    yield s"${(path :+ command).mkString(" ")} is under ${n} headings"
