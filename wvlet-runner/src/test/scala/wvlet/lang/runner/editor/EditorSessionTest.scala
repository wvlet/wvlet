/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.runner.editor

import wvlet.lang.api.LinePosition
import wvlet.lang.compiler.SourceIO
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

class EditorSessionTest extends UniTest:

  private def withFolder[A](files: (String, String)*)(body: (EditorSession, String) => A): A =
    val dir = s"target/editor-test/${ULID.newULIDString}"
    FileSystem.createDirectoryIfNotExists(IOPath.parse(dir))
    files.foreach((name, text) => SourceIO.writeString(s"${dir}/${name}", text))
    val session = EditorSession(dir, Some(dir))
    try body(session, dir)
    finally session.close()

  private def rows(r: EditorResponse) = r
    .outputs
    .filter(_.kind == "table")
    .map(_.rows.map(_.flatten))

  extension (s: EditorSession)
    private def all(text: String, path: String = "untitled.wv", maxRows: Int = 100) = s.run(
      text,
      path,
      None,
      maxRows
    )

    private def at(line: Int, text: String) = s.run(
      text,
      "untitled.wv",
      Some(LinePosition(line, 1)),
      100
    )

  test("run only the statement at the cursor, with the vals above it") {
    withFolder() { (s, _) =>
      val text = "val x = 5\n\nselect x as a\n\nfrom [[2]] as t(b)\n"
      val r1   = s.at(3, text)
      r1.status shouldBe "done"
      rows(r1) shouldBe List(List(List("5")))
      rows(s.at(5, text)) shouldBe List(List(List("2")))
    }
  }

  test("run nothing when the cursor is on no statement or on a definition") {
    withFolder() { (s, _) =>
      val text = "-- a comment\n\n\nmodel m = {\n  select 1 as a\n}\n\n\nfrom m\nsave to t1\n"
      Seq(1, 2, 4).foreach { line =>
        s.at(line, text).status shouldBe "empty"
      }
      // Nothing was saved
      s.all("from t1").status shouldBe "error"
    }
  }

  test("run a save with the cursor on any of its lines") {
    withFolder() { (s, _) =>
      Seq(1, 2, 3).foreach { line =>
        s.at(line, s"from [[${line}]] as t(a)\nselect a\nsave to t1\n").status shouldBe "done"
        rows(s.all("from t1")) shouldBe List(List(List(line.toString)))
      }
    }
  }

  test("link an unknown column to its line") {
    withFolder() { (s, _) =>
      val e =
        s.at(3, "from [[1]] as t(a)\n\nfrom [[1]] as t(a)\nselect no_such_column").outputs.last
      e.kind shouldBe "error"
      e.line shouldBe 4
    }
  }

  test("link an error of a run of all statements to the one that failed") {
    withFolder() { (s, _) =>
      val text = "from [[1]] as t(a)\n\nfrom [[1]] as t(a)\nselect no_such_column\n"
      val r    = s.all(text)
      rows(r) shouldBe List(List(List("1")))
      r.outputs.last.line shouldBe 4
      // With the cursor below the first line, too
      s.at(4, text).outputs.last.line shouldBe 4
    }
  }

  test("run a query though another one in the text has a type error") {
    withFolder() { (s, _) =>
      val text = "val x = 5\n\nfrom [[1]] as t(a)\nselect nosuch(a)\n\nfrom [[x]] as t(a)\n"
      rows(s.at(6, text)) shouldBe List(List(List("5")))
      s.at(3, text).status shouldBe "error"
      s.all(text).status shouldBe "error"
    }
  }

  test("never read another table in place of a name that a query of the text defines") {
    withFolder() { (s, _) =>
      s.all("from [[1]] as t(a)\nsave to t9").status shouldBe "done"
      val text =
        "from [[1]] as t(a)\nselect nosuch(a)\n\nfrom [[2]] as t(a)\nselect as t9\n\nfrom t9\n"
      val r = s.at(7, text)
      // Either the query above it or an error, but never the saved table
      rows(r).filter(_ != List(List("2"))) shouldBe Nil
    }
  }

  test("show the error of the query that runs when others have errors, too") {
    withFolder() { (s, _) =>
      val text = "from [[1]] as t(a)\nselect nosuch1(a)\n\nfrom [[1]] as t(a)\nselect nosuch2(a)\n"
      val e    = s.at(4, text).outputs.last
      e.message.getOrElse("") shouldContain "nosuch2"
      e.line shouldBe 5
    }
  }

  test("link an error of a val to the val") {
    withFolder() { (s, _) =>
      val r = s.all("from [[1]] as t(a)\n\nval x = nosuch(1)\n\nfrom [[x]] as t(a)\n")
      if r.status == "error" then
        (r.outputs.last.line >= 3) shouldBe true
    }
  }

  test("show the error of a broken file only for the names it defines") {
    withFolder("broken.wv" -> "-- the type is wrong\nmodel x = {\n  from (") { (s, _) =>
      s.all("from y").outputs.size shouldBe 1
      s.all("from x").outputs.size shouldBe 2
    }
  }

  private val padding = "-- so that the offsets are beyond those of the calling file\n\n"

  // The body of each has a mistake, at the line and column in the body
  private val mistakes = Seq(
    ("from [[1]] as t(a)\n  select nosuch(a) as b", 2, 10),
    ("from [[1]] as t(a)\n  select nocol", 2, 10),
    ("from [[1]] as t(a)\n  where nocol > 1", 2, 9),
    ("from [[1]] as t(a)\n  group by a\n  agg nosuch(a) as c", 3, 7),
    ("from [[1]] as t(a)\n  join [[1]] as u(b) on t.a = u.nocol", 2, 32),
    ("from [[1]] as t(a)\n  order by nocol", 2, 12),
    ("from [[1]] as t(a)\n  select upper() as b", 2, 10),
    ("from [[1]] as t(a)\n  select sql\"nosuch(a)\" as b", 2, 10),
    ("from [[1]] as t(a)\n  limit -1", 2, 3),
    ("from no_table", 1, 6),
    ("from 'no_file.csv'", 1, 6)
  )

  private def link(r: EditorResponse) =
    val e = r.outputs.filter(_.kind == "error").head
    (e.path.map(_.split('/').last).getOrElse(""), e.line, e.column)

  test("link a mistake in another file's model to that file") {
    mistakes.foreach { (body, line, column) =>
      withFolder("dep.wv" -> s"${padding}model m = {\n  ${body}\n}\n") { (s, dir) =>
        val col =
          if line == 1 then
            column + 2
          else
            column
        link(s.all("from m\n", s"${dir}/c.wv")) shouldBe ("dep.wv", line + 3, col)
        // Through another model
        val text = "model n = {\n  from m\n}\n\nfrom n\nselect *\n"
        link(s.all(text, s"${dir}/c.wv")) shouldBe ("dep.wv", line + 3, col)
      }
    }
  }

  test("link a mistake in the edited file to its line") {
    mistakes.foreach { (body, line, column) =>
      withFolder() { (s, _) =>
        link(s.all(s"${padding}${body}\n")) shouldBe ("untitled.wv", line + 2, column)
      }
    }
  }

  test("link a mistake in another file's def, whose parameter is replaced by the argument") {
    withFolder("defs.wv" -> s"${padding}def f(x: int): int = nosuch(x)\n") { (s, _) =>
      link(s.all("from [[1]] as t(a)\nselect f(a) as b\n")) shouldBe ("defs.wv", 3, 22)
    }
  }

  test("link a mistake in a model with arguments to the model") {
    val dep = s"${padding}model m(p: int) = {\n  from [[1]] as t(a)\n  where nocol = p\n}\n"
    withFolder("dep.wv" -> dep) { (s, _) =>
      link(s.all("from m(5)\n")) shouldBe ("dep.wv", 5, 9)
    }
  }

  test("link to the part of the query that uses it when two files can have the mistake") {
    // The same definitions at the same offsets, both reached by name
    val a = "model m1 = {\n  from [[1]] as t(a)\n  select nocol\n}\n"
    val b = "model m2 = {\n  from [[1]] as t(a)\n  select nocol\n}\n"
    withFolder("a.wv" -> a, "b.wv" -> b) { (s, dir) =>
      link(s.all("\nfrom m1\njoin m2 on true\n", s"${dir}/c.wv")) shouldBe ("c.wv", 3, 1)
      // A copy that the query doesn't use is no candidate
      link(s.all("\nfrom m1\n", s"${dir}/c.wv")) shouldBe ("a.wv", 3, 10)
    }
  }

  test("never link the offsets of SQL text") {
    // `t` is at offset 5 in the SQL text and in the query
    withFolder() { (s, _) =>
      s.all("from [[1]] as t(a)\nsave to t").status shouldBe "done"
      link(s.all("from t\nselect sql\"sqrt(t)\" as b\n")) shouldBe ("untitled.wv", 2, 8)
    }
  }

  test("show the error of another file that the query at the cursor uses") {
    withFolder("defs.wv" -> s"${padding}def f(x: int): int = nosuch2(x)\n") { (s, dir) =>
      val text = "from [[1]] as t(a)\nselect nosuch1(a)\n\nfrom [[1]] as t(a)\nselect f(a)\n"
      link(s.run(text, s"${dir}/c.wv", Some(LinePosition(5, 1)), 100)) shouldBe ("defs.wv", 3, 22)
    }
  }

  test("link a call without arguments to its name, not to the next token") {
    val dep =
      s"${padding}model m = {\n  from [['a']] as t(a)\n  select a.substring()\n}\n\nfrom [[1]] as t(b)\n"
    withFolder("dep.wv" -> dep) { (s, _) =>
      link(s.all("from m\n")) shouldBe ("dep.wv", 5, 12)
    }
  }

  test("never link a parameter without an argument into the definition") {
    val dep =
      s"${padding}model m(p: int) = {\n  from [[1]] as t(a)\n  where a = p\n}\n" +
        "def f(x: int): int = x + 1\n"
    withFolder("dep.wv" -> dep) { (s, dir) =>
      link(s.all("from m\n", s"${dir}/c.wv"))._1 shouldBe "c.wv"
      link(s.all("from [[1]] as t(a)\nselect f() as b\n", s"${dir}/c.wv"))._1 shouldBe "c.wv"
    }
  }

  test("link a column that has the name of a bound parameter to the definition") {
    val dep = s"${padding}model m(p: int) = {\n  from [[1]] as t(a)\n  select a as p\n}\n"
    withFolder("dep.wv" -> dep) { (s, dir) =>
      // Text of the calling file that has the name at the same offset is no match
      val text = "-- " + "p" * 150 + "\nfrom m(1)\n"
      link(s.all(text, s"${dir}/c.wv")) shouldBe ("dep.wv", 5, 15)
    }
  }

  test("link a syntax error in SQL text to the text") {
    val text = "select sql\"a +* (\" as b"
    withFolder(
      "dep.wv" ->
        s"${padding}model m1 = {\n  from [[1]] as t(a)\n  ${text}\n}\nmodel m2 = {\n  from sql\"select * frm t where\"\n}\n"
    ) { (s, dir) =>
      Seq("from m1" -> 5, "from m2" -> 8).foreach { (q, line) =>
        val r            = s.all(s"${q}\n", s"${dir}/c.wv")
        val (file, l, _) = link(r)
        (file, l) shouldBe ("dep.wv", line)
        r.outputs.last.message.getOrElse("").contains(".sql:") shouldBe false
      }
    }
  }

  test("link an error of the data to the statement") {
    withFolder() { (s, _) =>
      link(s.all("\nfrom [['x']] as t(a)\nselect a.to_int as b\n")) shouldBe ("untitled.wv", 2, 1)
    }
  }

  test("suggest no other engine") {
    val queries = Seq(
      "from [[1]] as t(a)\nselect nosuch(a)" -> "standard library function",
      "with r as {\n  from r\n}\nfrom r"     -> "recursive CTEs",
      s"create database 'target/editor-views/${System
          .nanoTime()}' as d\n\nfrom [[1]] as t(a)\nsave as view d.v" -> "save to d.v to keep",
      "from [[1]] as t(a)\nselect a::bit as b"                        -> "does not support BIT",
      "from pragma_version()" -> "does not support the table function pragma_version",
      "execute sql\"create index i on t(a)\"" -> "SQL statements are not supported"
    )
    withFolder() { (s, _) =>
      queries.foreach { (q, message) =>
        val m = s.all(q).outputs.last.message.getOrElse("")
        m shouldContain message
        m.toLowerCase.contains("duckdb") shouldBe false
      }
    }
  }

  test("read a table that an earlier query of the text saves") {
    withFolder() { (s, _) =>
      rows(s.all("from [[7]] as t(a)\nsave to t9\n\nfrom t9\n")) shouldBe List(List(List("7")))
    }
  }

  test("see edited definitions on the next run, and keep saved tables") {
    withFolder() { (s, _) =>
      rows(s.all("val x = 1\nselect x as a")) shouldBe List(List(List("1")))
      rows(s.all("val x = 2\nselect x as a")) shouldBe List(List(List("2")))
      rows(s.all("model m = {\n  select 1 as a\n}\nfrom m")) shouldBe List(List(List("1")))
      rows(s.all("model m = {\n  select 2 as a\n}\nfrom m")) shouldBe List(List(List("2")))
      s.all("select 7 as a\nsave to t1").status shouldBe "done"
      rows(s.all("from t1")) shouldBe List(List(List("7")))
    }
  }

  test("run the edited text in place of its saved copy") {
    withFolder(
      "a.wv" -> "model m = {\n  select 1 as a\n}\n",
      "b.wv" -> "model n = {\n  select 10 as a\n}\n"
    ) { (s, dir) =>
      val edited = "model m = {\n  select 2 as a\n}\nfrom m"
      rows(s.all(edited, s"${dir}/a.wv")) shouldBe List(List(List("2")))
      rows(s.all("from n", s"${dir}/a.wv")) shouldBe List(List(List("10")))
      // A change of another file takes effect, too
      SourceIO.writeString(s"${dir}/b.wv", "model n = {\n  select 20 as a\n}\n")
      rows(s.all("from n", s"${dir}/a.wv")) shouldBe List(List(List("20")))
    }
  }

  test("ignore a broken file that the query doesn't use") {
    withFolder(
      "ok.wv"     -> "model m = {\n  select 1 as a\n}\n",
      "broken.wv" -> "model x = {\n  from ("
    ) { (s, _) =>
      rows(s.all("from m")) shouldBe List(List(List("1")))
      val r = s.all("from x")
      r.status shouldBe "error"
      // Its cause is the broken file, unlike that of an unrelated error
      r.outputs.flatMap(_.path).mkString shouldContain "broken.wv"
      s.all("from 'no_such_file.csv'").outputs.size shouldBe 1
    }
  }

  test("read a file relative to the base folder") {
    withFolder("data.csv" -> "id,name\n1,a\n2,b\n") { (s, _) =>
      rows(s.all("from 'data.csv'\nwhere id = 2\nselect name")) shouldBe List(List(List("b")))
    }
  }

  test("return tests, debug tables, and the results before an error in order") {
    withFolder() { (s, _) =>
      val r = s.all("select 1 as a\ntest _.size should be 1\ntest _.size should be 2\n")
      r.outputs.map(o => (o.kind, o.passed)) shouldBe
        List("table" -> false, "test" -> true, "test" -> false)
      r.outputs.last.line shouldBe 3

      val e = s.all("select 1 as a\n\nfrom 'no_such_file.csv'\n")
      e.status shouldBe "error"
      e.outputs.last.kind shouldBe "error"
    }
  }

  test("report the location of a syntax error") {
    withFolder() { (s, _) =>
      val r = s.all("select 1 as a\nwhere (\n", "/w/q.wv")
      r.status shouldBe "error"
      r.outputs.last.path shouldBe Some("/w/q.wv")
      (r.outputs.last.line > 0) shouldBe true
    }
  }

  test("read the definitions of the text as it is now") {
    withFolder() { (s, _) =>
      Seq(1, 2).foreach { i =>
        rows(s.all(s"select ${i} as x select as a\n\nfrom a")).map(_.last) shouldBe
          List(List(s"${i}"), List(s"${i}"))
        rows(s.all(s"model m = { select ${i} as x }\n\nfrom m")) shouldBe List(List(List(s"${i}")))
      }
      s.all("from no_such_table select as b").status shouldBe "error"
      rows(s.at(3, "select 3 as x select as b\n\nfrom b")) shouldBe List(List(List("3")))
      // Nothing of the earlier runs is left
      s.all("from m").status shouldBe "error"
      val twice = "select 1 as x select as a\n\nfrom a\n\nfrom [[2]] as t(x) select as a\n\nfrom a"
      rows(s.at(3, twice)) shouldBe List(List(List("1")))
      rows(s.at(7, twice)) shouldBe List(List(List("2")))
    }
  }

  test("cut rows at the limit") {
    withFolder() { (s, _) =>
      val t = s.all("from [[1], [2], [3]] as t(a)", maxRows = 2).outputs.head
      t.rows.size shouldBe 2
      t.truncated shouldBe true
    }
  }

  test("keep every digit of a long, and NULL apart from text") {
    withFolder() { (s, _) =>
      val r = s.all("select 9007199254740993 as a, null as b, 'null' as c").outputs.head
      r.rows shouldBe List(List(Some("9007199254740993"), None, Some("null")))
    }
  }

  test("return the text of a command that prints") {
    withFolder() { (s, _) =>
      s.all("explain from [[1]] as t(a)").outputs.map(_.kind) shouldBe List("text")
    }
  }

end EditorSessionTest
