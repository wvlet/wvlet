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

/** Streams recorded from git 2.54, checked against `git` by GitOracleTest on the JVM */
object GitStreamFixtures:
  /**
    * `git fast-export --all --show-original-ids --use-done-feature` of a repository with two
    * commits: a.txt, dir/b.txt, and an executable run.sh; then a.txt changed and dir/b.txt deleted
    */
  val exportStream: String =
    """feature done
      |blob
      |mark :1
      |original-oid ce013625030ba8dba906f756967f9e9ca394464a
      |data 6
      |hello
      |
      |blob
      |mark :2
      |original-oid c1b0730e0133447badcfd47fd144e254807b06e1
      |data 1
      |x
      |blob
      |mark :3
      |original-oid 1a2485251c33a70432394c93fb89330ef214bfc9
      |data 10
      |#!/bin/sh
      |
      |reset refs/heads/main
      |commit refs/heads/main
      |mark :4
      |original-oid 20ae0e1d385fddc2d4c67ecd494df011c630e241
      |author Ann Author <ann@example.com> 1700000000 +0900
      |committer Carl Committer <carl@example.com> 1700000060 +0000
      |data 6
      |First
      |M 100644 :1 a.txt
      |M 100644 :2 dir/b.txt
      |M 100755 :3 run.sh
      |
      |blob
      |mark :5
      |original-oid 13ab7f7412573d479aa8b41ce1e29a9f9f2a62d5
      |data 12
      |hello again
      |
      |commit refs/heads/main
      |mark :6
      |original-oid f2701a168da8ac527519cc9a1ad897c2a661df31
      |author Ann Author <ann@example.com> 1700000100 -0530
      |committer Carl Committer <carl@example.com> 1700000160 +0000
      |data 39
      |Second
      |
      |Wvlet-Changeset: 01db/01br@3.1
      |from :4
      |M 100644 :5 a.txt
      |D dir/b.txt
      |
      |done
      |""".stripMargin

  /** The root trees of the two commits of [[exportStream]] */
  val firstTree: String  = "f9cfc893da0b95dab5df4cf1afa0723f2832db8e"
  val secondTree: String = "b2f7f0e363bf3bbb3c914e37be6e2467e17fe5c6"

  /** A fast-import stream with data in the delimited form */
  val delimitedStream: String =
    """blob
      |mark :1
      |data <<EOT
      |line one
      |line two
      |EOT
      |
      |commit refs/heads/main
      |mark :2
      |committer C <c@example.com> 1 +0000
      |data <<EOT
      |msg
      |EOT
      |M 100644 :1 f.txt
      |
      |""".stripMargin

  val delimitedBlob: String    = "line one\nline two\n"
  val delimitedMessage: String = "msg\n"

  /** Messages and the result of `git interpret-trailers --trailer 'Git-Commit: <sha>'` */
  val trailerSha: String = "0123456789012345678901234567890123456789"

  val appended: Seq[(String, String)] = Seq(
    ""                       -> s"\nGit-Commit: ${trailerSha}\n",
    "subj"                   -> s"subj\n\nGit-Commit: ${trailerSha}\n",
    "subj\n"                 -> s"subj\n\nGit-Commit: ${trailerSha}\n",
    "subj\n\n"               -> s"subj\n\nGit-Commit: ${trailerSha}\n\n",
    "subj\n\nbody\n"         -> s"subj\n\nbody\n\nGit-Commit: ${trailerSha}\n",
    "subj\n\nbody\n   \n"    -> s"subj\n\nbody\n   \nGit-Commit: ${trailerSha}\n",
    "subj\n\nA: b\n"         -> s"subj\n\nA: b\nGit-Commit: ${trailerSha}\n",
    "subj\n\nA: b\n\n\n"     -> s"subj\n\nA: b\nGit-Commit: ${trailerSha}\n\n\n",
    "subj\n\nA: b\n  cont\n" -> s"subj\n\nA: b\n  cont\nGit-Commit: ${trailerSha}\n",
    "A: b\n"                 -> s"A: b\n\nGit-Commit: ${trailerSha}\n",
    "subj\n\nbody\nSigned-off-by: x\nmore text\nmore\n" ->
      s"subj\n\nbody\nSigned-off-by: x\nmore text\nmore\nGit-Commit: ${trailerSha}\n",
    s"subj\n\nGit-Commit: ${trailerSha}\n"       -> s"subj\n\nGit-Commit: ${trailerSha}\n",
    s"subj\n\nGit-Commit: ${trailerSha}\nX: y\n" ->
      s"subj\n\nGit-Commit: ${trailerSha}\nX: y\nGit-Commit: ${trailerSha}\n",
    "subj\n# c\n\nA: b\n# comment\n" -> s"subj\n# c\n\nA: b\nGit-Commit: ${trailerSha}\n# comment\n"
  )

end GitStreamFixtures
