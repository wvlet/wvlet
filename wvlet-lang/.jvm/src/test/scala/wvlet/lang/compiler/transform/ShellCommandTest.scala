package wvlet.lang.compiler.transform

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import scala.util.Random

/** Runs the scripts of [[ShellCommand]] in the machine's bash */
class ShellCommandTest extends UniTest:

  // `@` marks a hole in the commands below
  private def parse(command: String): Either[ShellCommand.Refused, ShellCommand] = ShellCommand
    .parse(command.split("@", -1).toList)

  private def refusal(command: String): String =
    parse(command) match
      case Left(r) =>
        r.reason
      case Right(c) =>
        fail(s"accepted: ${command}")

  // Prints each argument between < and >
  private val show = "show() { printf '<%s>' \"$@\"; }\n"

  private lazy val folder: Path =
    val dir = Files.createTempDirectory("wvlet-shell")
    // Files that an unquoted * would match
    List("f1", "f2").foreach(f => Files.writeString(dir.resolve(f), ""))
    dir

  override def afterAll: Unit = FileSystem.deleteRecursively(IOPath.parse(folder.toString))

  /** The exit code and the output */
  private def bash(script: String): (Int, String) =
    val out  = Files.createTempFile("wvlet-shell", ".out")
    val proc = ProcessBuilder("bash", "-c", script)
      .directory(folder.toFile)
      .redirectInput(java.io.File("/dev/null"))
      .redirectErrorStream(true)
      .redirectOutput(out.toFile)
      .start()
    try
      if !proc.waitFor(20, TimeUnit.SECONDS) then
        proc.destroyForcibly()
        fail(s"bash didn't end: ${script}")
      (proc.exitValue(), Files.readString(out))
    finally
      Files.delete(out)

  private def run(command: String, values: String*): (Int, String) =
    parse(command) match
      case Right(c) =>
        bash(
          c.render(values)
            .replaceFirst("\n", s"\n${java.util.regex.Matcher.quoteReplacement(show)}")
        )
      case Left(r) =>
        fail(s"refused: ${command}: ${r.reason}")

  private val hostile = List(
    "a  b",
    "*",
    "'",
    "\"",
    "'; echo RAN; '",
    "\"; echo RAN; \"",
    "a\necho RAN",
    "a; echo RAN #",
    "\\",
    "a\\",
    "(echo RAN)",
    "<(echo RAN)",
    "f?",
    "{a,b}",
    "~",
    "!!",
    "",
    " ",
    "a[0]",
    "日本語"
  )

  test("pass any value as one word") {
    hostile.foreach { v =>
      run("show @", v) shouldBe (0, s"<${v}>")
      run("show \"@\"", v) shouldBe (0, s"<${v}>")
      run("show --name=@.log", v) shouldBe (0, s"<--name=${v}.log>")
      run("show \"a @ b\" c", v) shouldBe (0, s"<a ${v} b><c>")
      run("x=@; show \"$x\"", v) shouldBe (0, s"<${v}>")
      run("for i in @ @; do show \"$i\"; done", v, "z") shouldBe (0, s"<${v}><z>")
      run("show 'q' \"$(show 1)\" @", v) shouldBe (0, s"<q><<1>><${v}>")
      run("if false; then show y; else show @; fi", v) shouldBe (0, s"<${v}>")
      run("cat <<< @", v) shouldBe (0, s"${v}\n")
    }
  }

  test("refuse a value that the shell could run later") {
    // Each of these runs a command substitution in the value of a variable
    val arithmetic = List("n=@; : $((n+1))", "n=@; [[ $n -eq 1 ]]", "n=@; declare \"$n=1\"")
    arithmetic.foreach { command =>
      List("a[$(echo RAN)]", "a[`echo RAN`]", "$HOME", "a\u0000b").foreach { v =>
        val e = intercept[WvletLangException] {
          run(command, v)
        }
        e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
        e.getMessage.contains("RAN") shouldBe false
      }
    }
  }

  test("refuse holes where a value isn't one word of data") {
    refusal("show 'a @'") shouldContain "single quotes"
    refusal("show $@") shouldContain "follows a $"
    refusal("show \"$@\"") shouldContain "follows a $"
    refusal("show \\@") shouldContain "backslash"
    refusal("show `show @`") shouldContain "backquotes"
    refusal("show $(show @)") shouldContain "$( )"
    refusal("show \"$(show \"@\")\"") shouldContain "$( )"
    refusal("show $((1 + @))") shouldContain "$(( ))"
    refusal("show ${x:-@}") shouldContain "${ }"
    refusal("show $[@]") shouldContain "$[ ]"
    refusal("((x = @))") shouldContain "(( ))"
    refusal("OPTIND=@; show a") shouldContain "calculate"
    refusal("[[ @ -eq 1 ]]") shouldContain "[["
    refusal("a[@]=1") shouldContain "follows a ["
    refusal("show [@]*") shouldContain "follows a ["
    refusal("show x # @") shouldContain "comment"
    refusal("cat <<EOF\n@\nEOF") shouldContain "heredoc"
    refusal("cat <(show @)") shouldContain "process substitution"
  }

  test("refuse a hole that chooses what runs") {
    List(
      "@",
      "@ x",
      "\"@\"",
      "bin/@",
      "A=1 @",
      "a; @",
      "a | @",
      "a && @",
      "a\n@",
      "(@)",
      "if @; then a; fi",
      "! @",
      "time -p @",
      "> f @",
      "2> f @",
      ">| f @",
      "&> f @",
      "< f A=1 @"
    ).foreach(c => refusal(c) shouldContain "program")
  }

  test("refuse a hole that a program of the shell could run") {
    List(
      "eval @",
      "eval \"@\"",
      "\"eval\" @",
      "'eval' @",
      "\\eval @",
      "ev\"al\" @",
      "> f eval @",
      "A=1 eval x @",
      "exec @",
      ". @",
      "trap @ EXIT",
      "let @",
      "mapfile -c 1 -C @ a <<< x",
      "compgen -C @",
      "hash -p @ ls",
      "enable -f @ foo",
      "read -r @ <<< /evil",
      "unset @",
      "getopts o @",
      "sleep 0 & wait -p @ $!",
      "set -o @",
      "eval : fi A=@",
      "eval : do x @",
      "eval : [[ a ]] x @",
      "read -r do x @ <<< a",
      "printf -v @ x",
      "printf \"-v\" @ x",
      "printf \"abc%n\" @",
      "test -v @",
      "[ a -a -v @ ]",
      "[ \"-v\" @ ]"
    ).foreach(c => refusal(c) shouldContain "could run it")
    List("export @", "A=1 export \"@\"").foreach(c => refusal(c) shouldContain "variable")
  }

  test("refuse holes after what the lexer doesn't follow") {
    List(
      "show $(show $'\\''); show \"') \"; eval : @ '\"' #'",
      "show \"${x:-{}\"; eval \":}\" @",
      "show \"${x:-it's}\" '}\" @ '",
      "{fd}>/dev/null @",
      "function f { @; }; f",
      "coproc P { @; }",
      "select x in a; do show @; done",
      "show ${ eval : } @; }",
      "show \"${ eval : } @; }\"",
      "show ${|eval : } @; }",
      "show \"$$(show '\"') \"; show \"'\"; eval : @ '\"' #'",
      "[[ a =~ (#) ]] || show '\n]] ; show \" ' ; eval : @ '\"' #'",
      "[[ a =~ ( ]] ) || 1 -eq @ ]] || true",
      "[[ (a) ]] && show @",
      "[[ a ]] && show @",
      "A=1 [[ || eval : ]] x @",
      "> /dev/null [[ || eval : ]] x @",
      "for i in do [[ ; do eval : ]] x @; done",
      "case [[ in\n[[) eval : ]] x @ ;; esac",
      "case @ in a) show b ;; esac",
      "set -- a; for i do eval @; done",
      "for ((i=0;i<1;i++)) do @; done",
      "{eval,:,${x}/a} @",
      "declare -x @",
      "declare -n r=@",
      "declare \"-n\" r=@",
      "declare \\-n r=@",
      "declare $o r=@",
      "declare -n r; r=@",
      "shopt -s @",
      "shopt -s expand_aliases\nalias x=\"eval : \"\nx @",
      "\"alias\" x=eval; x @",
      "${x}eval @",
      "E=eval; $E @",
      "x=a/eval; ${x##*/} @",
      "$(echo eval : a/b) @",
      "set -o history -o histexpand\nshow eval :\n!!:1-2 @",
      "set -H; show @",
      "set $o; show @",
      "$'eval' @",
      "$'\\145val' @",
      "$\"eval\" @",
      "{eval,x} @",
      "ev?l @",
      "a[ @ ]=1",
      "a=([ @ ]=1)",
      "a=(x @)",
      "show \"$\\\n(show @)\"",
      "show $\\\n(show @)",
      "ev\\\nal @",
      "((show \"))\"); show 'a') ; show @",
      "show $((show 1 # ))\n)); show @",
      "show $(case a in a) echo ;; esac) @",
      "show `show` @",
      "show >\\\n(cat) @"
    ).foreach(c => refusal(c) shouldContain "it comes after")
  }

  test("accept values next to constructs that the lexer follows") {
    run("show $((16#ff)) $((1<<2)) @", "a") shouldBe (0, "<255><4><a>")
    run("d=/bin; $d/echo @; \"${d}/echo\" @", "a  b", "c") shouldBe (0, "a  b\nc\n")
    run("set -euo pipefail; set -x +x 2> /dev/null; show @", "a") shouldBe (0, "<a>")
    run("export A=@; show \"$A\"", "a  b") shouldBe (0, "<a  b>")
    run("show @ 2> /dev/null > /dev/stdout", "a") shouldBe (0, "<a>")
    run("((1 < 2)) && show \"${#x}\" @", "a") shouldBe (0, "<0><a>")
    run("x=@; show \"$(show \"$x\" 'b c' | cat)\" @", "a  b", "d") shouldBe (0, "<<a  b><b c>><d>")
    run("if [ ! -f none ]; then show @; fi", "x y") shouldBe (0, "<x y>")
    run("for i in 1 2\ndo show $i @; done", "x y") shouldBe (0, "<1><x y><2><x y>")
    run("for i in @; do show \"$i\"; done", "x y") shouldBe (0, "<x y>")
    run("show do @", "x y") shouldBe (0, "<do><x y>")
    run("show $$x @ > /dev/null; show \"${x:-a}\" @", "b", "c d") shouldBe (0, "<a><c d>")
  }

  test("refuse unclosed quotes and reserved names") {
    refusal("show @ 'a") shouldContain "unclosed"
    refusal("show @ \"a") shouldContain "unclosed"
    refusal("show @ $(a") shouldContain "unclosed"
    refusal("show @ \\") shouldContain "unclosed"
    refusal("show $__wv_1 @") shouldContain "reserved"
  }

  test("tell which hole is refused") {
    parse("show @ '@'").left.toOption.map(_.hole) shouldBe Some(1)
  }

  test("run a command without holes as it is written") {
    run("show \"${x:-dont} it's\" $(show a) | cat") shouldBe (0, "<dont it's><<a>>")
  }

  test("fail when a line or a part of a pipe fails") {
    run("false\nshow @", "x") shouldBe (1, "")
    run("false | cat\nshow @", "x") shouldBe (1, "")
  }

  test("accept redirections and continued lines") {
    run("show @ &> /dev/null; show b", "a") shouldBe (0, "<b>")
    run("show \\\n  @", "a  b") shouldBe (0, "<a  b>")
    refusal("A=1 \\\n @") shouldContain "program"
  }

  // The output with a hostile value must be the output with a plain one, but for the value
  test("print the same for any value in generated commands") {
    val random    = Random(20261224)
    val fragments = Vector(
      "show ",
      "show a ",
      "@",
      "@",
      "@",
      " ",
      " ",
      "\"",
      "\"",
      "'",
      "\\",
      "$",
      "$x",
      "x=",
      "; ",
      "\n",
      " | cat; ",
      "$(show c)",
      "\"$(show \"d e\")\"",
      "${x:-f}",
      "'g h'",
      "$'i'",
      "#",
      "&& ",
      "[",
      "]",
      "[[ ",
      " ]]",
      "(",
      ")",
      "{",
      "}",
      "if true; then ",
      "; fi",
      "`show j`",
      "$((1+2))",
      "<<< ",
      "k=l",
      "f?",
      "case ",
      "\\\n",
      "~",
      "=",
      "\"eval\" ",
      "> /dev/null ",
      "2>&1 ",
      "((1)) && ",
      "\"${x:-it's}\"",
      "$$",
      "export ",
      "do ",
      "for i in a; do ",
      "; done",
      "function f { ",
      "; }; f",
      "[[ a ]] ",
      "then ",
      "$'\\''",
      "${x:-{}",
      "{fd}>/dev/null ",
      "do x ",
      "read -r ",
      "=~ ",
      "${ ",
      "declare -n r=",
      "wait -p ",
      "${x}eval ",
      "in ",
      "x[",
      "x=(",
      "eval "
    )
    val plain   = "Zq7Zq"
    val values  = hostile.filterNot(v => v.isEmpty || v == "日本語")
    var checked = 0
    var tried   = 0
    while checked < 100 && tried < 200000 do
      tried += 1
      val command =
        "show " +
          List.fill(2 + random.nextInt(9))(fragments(random.nextInt(fragments.size))).mkString
      parse(command)
        .toOption
        // $$ is another number in each run
        .filter(c => c.holeCount > 0 && !command.contains("$$"))
        .foreach { c =>
          val expected = run(command, List.fill(c.holeCount)(plain)*)
          if expected._1 == 0 && expected._2.contains(plain) then
            checked += 1
            val v      = values(random.nextInt(values.size))
            val actual = run(command, List.fill(c.holeCount)(v)*)
            if actual != (0, expected._2.replace(plain, v)) then
              fail(s"value [${v}] in [${command}]: ${actual} instead of ${expected}")
        }
    debug(s"${checked} of ${tried} commands")
    checked shouldBe 100
  }

end ShellCommandTest
