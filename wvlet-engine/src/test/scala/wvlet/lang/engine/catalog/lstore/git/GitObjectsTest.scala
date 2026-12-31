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
package wvlet.lang.engine.catalog.lstore.git

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.engine.expr.Sha1
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/**
  * Git objects, streams, trailers, and LFS pointers against recorded git results, on every platform
  */
class GitObjectsTest extends UniTest:
  import GitStreamFixtures.*

  private def utf8(s: String) = s.getBytes(StandardCharsets.UTF_8)

  test("compute SHA-1 in one piece or many") {
    Encoding.sha1("") shouldBe "da39a3ee5e6b4b0d3255bfef95601890afd80709"
    Encoding.sha1("abc") shouldBe "a9993e364706816aba3e25717850c26c9cd0d89d"
    Encoding.sha1("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq") shouldBe
      "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
    val million = Array.fill(1000000)('a'.toByte)
    Encoding.sha1(million) shouldBe "34aa973cd4c4daa4f61eeb2bdbad27316534016f"
    // Pieces that straddle 64-byte blocks and the 56-byte padding boundary
    Seq(1, 55, 56, 63, 64, 65, 1000).foreach { n =>
      val d = Sha1()
      million.grouped(n).take(200000 / n + 1).foreach(p => d.update(p))
      val fed = million.grouped(n).take(200000 / n + 1).map(_.length).sum
      d.hexDigest() shouldBe Encoding.sha1(million.take(fed))
    }
    Seq(55, 56, 57, 63, 64, 119, 120).foreach { n =>
      val bytes = Array.tabulate(n)(_.toByte)
      Sha1().update(bytes.take(7)).update(bytes.drop(7)).hexDigest() shouldBe Encoding.sha1(bytes)
    }
  }

  test("hash blobs and trees") {
    GitObjects.blobSha(Array.emptyByteArray).hex shouldBe "e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"
    GitObjects.blobSha(utf8("hello\n")).hex shouldBe "ce013625030ba8dba906f756967f9e9ca394464a"
    GitObjects.treeSha(Nil) shouldBe GitSha.emptyTree
    // `b` is a tree, so it sorts as `b/`, after `b-c` and `b.txt`
    val entries = Seq(
      GitTreeEntry("b", GitMode.Tree, GitSha.emptyTree),
      GitTreeEntry("b.txt", GitMode.File, GitSha("ce013625030ba8dba906f756967f9e9ca394464a")),
      GitTreeEntry("b-c", GitMode.Executable, GitSha("e69de29bb2d1d6434b8b29ae775ad8c2e48c5391"))
    )
    GitObjects.sortTree(entries).map(_.name) shouldBe Seq("b-c", "b.txt", "b")
    GitObjects.treeSha(entries).hex shouldBe "dafbd8421f61cd872486ce2907abb327f6cdbed1"
    intercept[WvletLangException] {
      GitObjects.treeSha(entries :+ GitTreeEntry("b", GitMode.File, GitSha.emptyTree))
    }
    intercept[WvletLangException](GitTreeEntry("a/b", GitMode.File, GitSha.emptyTree))
    intercept[WvletLangException](GitSha("ABC"))
    intercept[WvletLangException](GitMode.of("100600"))
  }

  test("keep identities as old or unusual commits have them") {
    val line = "A <a@b> 1300000000 +051800"
    GitIdent.parse(line).format shouldBe line
    intercept[WvletLangException](GitIdent.parse("A <a@b> 1300000000 0900"))
    val (name, email) = GitSync.identityOf("X <>")
    GitIdent.at(name, email, 0L).format shouldBe s"X <${email}> 0 +0000"
  }

  test("parse a recorded fast-export stream and recompute its commit ids") {
    val cmds = GitFastExport.parse(utf8(exportStream))
    cmds.head shouldBe GitStreamCommand.Feature("done")
    cmds.last shouldBe GitStreamCommand.Done
    val blobs =
      cmds
        .collect { case GitStreamCommand.Blob(Some(m), Some(oid), data) =>
          GitObjects.blobSha(data) shouldBe oid
          m -> oid
        }
        .toMap
    blobs.size shouldBe 4
    cmds.collect { case r: GitStreamCommand.Reset =>
      r
    } shouldBe Seq(GitStreamCommand.Reset("refs/heads/main", None))
    val Seq(first, second) = cmds.collect { case c: GitStreamCommand.Commit =>
      c
    }
    first.message shouldBe "First\n"
    first.author shouldBe Some(GitIdent("Ann Author", "ann@example.com", 1700000000L, "+0900"))
    second.author.map(_.tz) shouldBe Some("-0530")
    second.from shouldBe Some(GitCommitRef.Mark(4))
    second.changes.last shouldBe GitFileChange.Delete("dir/b.txt")
    GitTrailers.changeset(second.message) shouldBe Some(GitChangesetTrailer("01db", "01br", 3, 1))

    def files(c: GitStreamCommand.Commit, base: Map[String, (GitMode, GitSha)]) =
      c.changes
        .foldLeft(base) {
          case (m, GitFileChange.Modify(mode, GitDataRef.Mark(id), path)) =>
            m + (path -> (mode, blobs(id)))
          case (m, GitFileChange.Delete(path)) =>
            m - path
          case (_, other) =>
            fail(s"Unexpected change ${other}")
        }
    def tree(f: Map[String, (GitMode, GitSha)]) = GitObjects.buildTree(
      f.map { case (p, (m, s)) =>
        (p, m, s)
      }
    )
    val f1 = files(first, Map.empty)
    val f2 = files(second, f1)
    tree(f1).hex shouldBe firstTree
    tree(f2).hex shouldBe secondTree
    val c1 = GitObjects.commitSha(
      GitCommit(tree(f1), Nil, first.author.get, first.committer, first.message)
    )
    c1 shouldBe first.originalOid.get
    GitObjects.commitSha(
      GitCommit(tree(f2), Seq(c1), second.author.get, second.committer, second.message)
    ) shouldBe second.originalOid.get

    // The writer's stream parses back to the same commands; it always ends data with the optional LF
    val rewritten = String(GitFastImport.toBytes(cmds), StandardCharsets.UTF_8)
    GitFastExport.parse(utf8(rewritten)).filterNot(_.isInstanceOf[GitStreamCommand.Blob]) shouldBe
      cmds.filterNot(_.isInstanceOf[GitStreamCommand.Blob])
    rewritten shouldContain "M 100755 :3 run.sh\n"
    rewritten shouldContain "data 39\nSecond\n\nWvlet-Changeset: 01db/01br@3.1\n\nfrom :4\n"
  }

  test("read data in the delimited form") {
    // git allows an LF after the delimiter, as after byte-count data
    val withLf = GitFastExport.parse(utf8(delimitedStream.replace("EOT\nM", "EOT\n\nM")))
    withLf.collectFirst { case c: GitStreamCommand.Commit =>
      c.changes.size
    } shouldBe Some(1)
    val cmds = GitFastExport.parse(utf8(delimitedStream))
    val blob =
      cmds
        .collectFirst { case b: GitStreamCommand.Blob =>
          b
        }
        .get
    String(blob.data, StandardCharsets.UTF_8) shouldBe delimitedBlob
    cmds.collectFirst { case c: GitStreamCommand.Commit =>
      c.message
    } shouldBe Some(delimitedMessage)
  }

  test("quote and read paths in C style") {
    GitStream.quotePath("plain/path name.txt") shouldBe "plain/path name.txt"
    GitStream.quotePath("a b", quoteSpace = true) shouldBe "\"a b\""
    GitStream.quotePath("tab\tand\\\"q\"") shouldBe "\"tab\\tand\\\\\\\"q\\\"\""
    GitStream.readPath("\"\\346\\227\\245 x\\ty\" rest", 0, toSpace = true) shouldBe ("日 x\ty", 19)
    GitStream.readPath("R a b", 2, toSpace = true) shouldBe ("a", 3)
    val emoji = "a 😀 \"q\".txt"
    GitStream.readPath(GitStream.quotePath(emoji), 0, toSpace = false)._1 shouldBe emoji
    intercept[WvletLangException](GitStream.readPath("\"a\\1\"", 0, toSpace = false))
    val cmds = GitFastExport.parse(
      utf8(
        "commit refs/heads/x\ncommitter C <c@e> 1 +0000\ndata 0\n" +
          "R \"a b\" c d\nC x \"y\\\"z\"\nM 040000 4b825dc642cb6eb9a060e54bf8d69288fbee4904 t\n" +
          "deleteall\n\n"
      )
    )
    cmds.head.asInstanceOf[GitStreamCommand.Commit].changes shouldBe
      Seq(
        GitFileChange.Rename("a b", "c d"),
        GitFileChange.Copy("x", "y\"z"),
        GitFileChange.Modify(GitMode.Tree, GitDataRef.Object(GitSha.emptyTree), "t"),
        GitFileChange.DeleteAll
      )
  }

  test("reject malformed streams") {
    Seq(
      "commit refs/heads/x\ndata 0\n",
      "blob\ndata 10\nshort",
      "bogus\n",
      "commit refs/heads/x\ncommitter C <c@e> 1 +0000\ndata 0\nN inline :1\n",
      "blob\nmark :0\ndata 0\n"
    ).foreach { s =>
      intercept[WvletLangException](GitFastExport.parse(utf8(s)))
    }
  }

  test("format and parse identities") {
    val i = GitIdent.at("Ann", "ann@example.com", 1700000000999L, 9 * 60)
    i.format shouldBe "Ann <ann@example.com> 1700000000 +0900"
    GitIdent.at("A", "a@b", -1L, -330).format shouldBe "A <a@b> -1 -0530"
    GitIdent.parse("<a@b> 5 -0000") shouldBe GitIdent("", "a@b", 5, "-0000")
    GitIdent.parse("Full Name <x@y> 7 +0100").name shouldBe "Full Name"
    intercept[WvletLangException](GitIdent.parse("No Email 1 +0000"))
    intercept[WvletLangException](GitIdent("a<b", "x", 1, "+0000"))
  }

  test("append trailers as git interpret-trailers") {
    appended.foreach { (message, expected) =>
      GitTrailers.append(message, Seq(GitTrailers.GitCommitKey -> trailerSha)) shouldBe expected
    }
    val sha = GitSha(trailerSha)
    val m   = GitTrailers.withGitCommit("Fix it\n\nSigned-off-by: A <a@b>\n", sha)
    m shouldBe s"Fix it\n\nSigned-off-by: A <a@b>\nGit-Commit: ${trailerSha}\n"
    GitTrailers.gitCommit(m) shouldBe Some(sha)
    GitTrailers.parse(m) shouldBe Seq("Signed-off-by" -> "A <a@b>", "Git-Commit" -> trailerSha)
    GitTrailers.gitCommit("Title only\n") shouldBe None
    // A title alone is never a trailer block
    GitTrailers.parse("Git-Commit: x\n") shouldBe Nil
    GitTrailers.parse("t\n\nA: b\n  more\n") shouldBe Seq("A" -> "b more")
    intercept[WvletLangException](GitTrailers.append("t", Seq("Bad Key" -> "v")))
  }

  test("format and parse changeset trailers") {
    val t = GitChangesetTrailer("01JDB", "01JBR", 42, 3)
    t.value shouldBe "01JDB/01JBR@42.3"
    GitChangesetTrailer.parse(t.value) shouldBe Some(t)
    GitChangesetTrailer.parse("db/br@1") shouldBe None
    GitChangesetTrailer.parse("db@1.2") shouldBe None
    val m = GitTrailers.withChangeset("Add files\n", t)
    m shouldBe "Add files\n\nWvlet-Changeset: 01JDB/01JBR@42.3\n"
    GitTrailers.changeset(m) shouldBe Some(t)
    // The last one wins when a squash carried several
    val later = t.copy(version = 43, txOrdinal = 0)
    GitTrailers.changeset(GitTrailers.withChangeset(m, later)) shouldBe Some(later)
    intercept[WvletLangException](GitChangesetTrailer("a/b", "c", 1, 0))
  }

  test("format and parse Git LFS pointers") {
    // The example of the Git LFS spec
    val text =
      "version https://git-lfs.github.com/spec/v1\n" +
        "oid sha256:4d7a214614ab2935c943f9e0ff69d22eadbb8f32b1258daaa5e2ca24d17e2393\n" +
        "size 12345\n"
    val p = GitLfsPointer.parse(utf8(text)).get
    p shouldBe
      GitLfsPointer("4d7a214614ab2935c943f9e0ff69d22eadbb8f32b1258daaa5e2ca24d17e2393", 12345)
    p.format shouldBe text
    GitLfsPointer.of(utf8("hello\n")) shouldBe
      GitLfsPointer("5891b5b522d5df086d0ff0b110fbd9d21bb4fc7163af34d08286a2e846f6be03", 6)
    // Extra keys must keep the keys sorted
    GitLfsPointer.parse(utf8(text.replace("size", "ext-0-foo x\nsize"))) shouldBe None
    GitLfsPointer.parse(utf8(text + "x-extra 1\n")) shouldBe Some(p)
    GitLfsPointer.parse(utf8(text.stripSuffix("\n"))) shouldBe None
    GitLfsPointer.parse(utf8(text.replace("sha256:", "sha1:"))) shouldBe None
    GitLfsPointer.parse(utf8("hello\n")) shouldBe None
  }

end GitObjectsTest
