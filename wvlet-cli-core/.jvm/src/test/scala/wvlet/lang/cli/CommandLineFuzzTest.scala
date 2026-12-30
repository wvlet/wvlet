package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.QueryTimeout
import wvlet.uni.test.UniTest
import wvlet.uni.test.check.Gen

import scala.util.Random

/**
  * Any command line must parse or end in an error for its author. Command lines are only parsed: a
  * changed one may name a command that deletes or uploads. See design/testing.md
  */
class CommandLineFuzzTest extends UniTest:

  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withSlowInputMillis(2000)
    .withCorpusDir("wvlet-cli-core/src/test/resources/fuzz")

  private var accepted = 0

  private def check(body: => Any): Unit =
    try
      body
      accepted += 1
    catch
      case e: WvletLangException if CommandLineFuzzTest.isExpected(e) =>

  /** The words of the commands, by the path that leads to them */
  private lazy val commands: IndexedSeq[(Seq[String], CommandSpec)] =
    def under(path: Seq[String]): Seq[(Seq[String], CommandSpec)] =
      val spec = CommandSpec.of(WvletCli.launcher, path)
      (path -> spec) +: spec.commands.flatMap(c => under(path :+ c))
    under(Nil).toIndexedSeq

  private def commandLine(using r: Random): Seq[String] =
    def pick[A](xs: IndexedSeq[A]): A = xs(r.nextInt(xs.size))
    val (path, spec)                  = pick(commands)
    val prefixes                      = spec.options.flatMap(_.prefixes).toIndexedSeq
    def value: String                 = pick(CommandLineFuzzTest.values)
    val args                          =
      Seq
        .fill(r.nextInt(6)) {
          r.nextInt(8) match
            case 0 =>
              Seq(value)
            case 1 =>
              Seq(pick(prefixes) + "=" + value)
            case 2 =>
              Seq(pick(prefixes) + value)
            case 3 =>
              val p = pick(prefixes)
              Seq(p.take(r.nextInt(p.length + 1)))
            case 4 =>
              Seq(pick(prefixes))
            case _ =>
              Seq(pick(prefixes), value)
        }
        .flatten
    val line = path ++ args
    if line.nonEmpty && r.nextInt(6) == 0 then
      line.patch(r.nextInt(line.size), Seq(value), 1)
    else
      line

  test("should parse any command line or refuse it") {
    accepted = 0
    fuzzGen("command-line", Gen(p => commandLine(using Random(p.rng.nextLong())))) { args =>
      check(UnknownOption.reject(WvletCli.launcher, args))
    }
    info(s"${accepted} command lines were accepted")
    accepted >= 100 shouldBe true
  }

  test("should parse any value of an option or refuse it") {
    fuzzString("option-value").withSeeds(CommandLineFuzzTest.values*) { text =>
      check(QueryTimeout.parseMillis(text))
      check(GitSyncTransport.parseSize(text))
      check(WvletJobCommand.parseSeconds(text))
      check(WvletJobCommand.parseLabels(Seq(text, "a=b")))
      check(WvletWorkspaceCommand.parseInterval(text))
      check(GitRemoteHelper.parseUrl(text))
    }
  }

  test("should refuse a size beyond a long") {
    for size <- Seq("99999999999999999999", "9223372036854775807k", "9999999999G") do
      intercept[WvletLangException](GitSyncTransport.parseSize(size)).getMessage shouldContain
        s"Not a size (like 50MB): ${size}"
    GitSyncTransport.parseSize("9223372036854775807") shouldBe Long.MaxValue
  }

end CommandLineFuzzTest

object CommandLineFuzzTest:
  val values: IndexedSeq[String] = IndexedSeq(
    "",
    " ",
    "-",
    "--",
    "---",
    "=",
    "-=x",
    "--=x",
    "-1",
    "0",
    "99999999999999999999",
    "1.5",
    "30s",
    "500ms",
    "2h",
    "1d",
    "manual",
    "50MB",
    "9999999999G",
    "pr=123",
    "=x",
    "from t",
    "a b",
    "'",
    "\"",
    "\\",
    "$HOME",
    "*",
    "[",
    "(",
    "\u0000",
    "\ud800",
    "é𝕏",
    "x" * 3000,
    "/a/b#w",
    "s3://b/db#docs",
    "-h",
    "--help",
    "-hx",
    "--no-such"
  )

  /** Whether the error is for the author of the input, not of a bug */
  def isExpected(e: WvletLangException): Boolean = e.getCause == null && !e.statusCode.isBug

end CommandLineFuzzTest
