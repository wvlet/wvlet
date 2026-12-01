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

  test("link an error without a location to its statement") {
    withFolder() { (s, _) =>
      val e =
        s.at(3, "from [[1]] as t(a)\n\nfrom [[1]] as t(a)\nselect no_such_column").outputs.last
      e.kind shouldBe "error"
      e.line shouldBe 3
    }
  }

  test("link an error of a run of all statements to the one that failed") {
    withFolder() { (s, _) =>
      val text = "from [[1]] as t(a)\n\nfrom [[1]] as t(a)\nselect no_such_column\n"
      val r    = s.all(text)
      rows(r) shouldBe List(List(List("1")))
      r.outputs.last.line shouldBe 3
      // With the cursor below the first line, too
      s.at(4, text).outputs.last.line shouldBe 3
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
