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
import wvlet.uni.test.UniTest

/** The pure parts of the GitHub remote and LFS: URLs, times, and gitattributes patterns */
class GitHubRemoteUnitTest extends UniTest:
  test("should find the repository and API of a remote URL") {
    GitHubRepo.parse("https://github.com/org/repo.git") shouldBe
      GitHubRepo("https://api.github.com", "org", "repo")
    GitHubRepo.parse("git@github.com:org/repo.git") shouldBe
      GitHubRepo("https://api.github.com", "org", "repo")
    GitHubRepo.parse("https://user:secret@ghe.example.com/team/proj") shouldBe
      GitHubRepo("https://ghe.example.com/api/v3", "team", "proj")
    GitHubRepo.parse("http://127.0.0.1:8080/org/repo", Some("http://127.0.0.1:8080/api")) shouldBe
      GitHubRepo("http://127.0.0.1:8080/api", "org", "repo")
    val e = intercept[WvletLangException](GitHubRepo.parse("https://user:secret@host/repo"))
    e.getMessage shouldNotContain "secret"
  }

  test("should find the default LFS endpoint of a remote URL") {
    GitLfs.endpointOf("https://github.com/org/repo") shouldBe
      Some("https://github.com/org/repo.git/info/lfs")
    GitLfs.endpointOf("https://github.com/org/repo.git") shouldBe
      Some("https://github.com/org/repo.git/info/lfs")
    GitLfs.endpointOf("git@github.com:org/repo.git") shouldBe
      Some("https://github.com/org/repo.git/info/lfs")
    GitLfs.endpointOf("https://x:token@github.com/org/repo") shouldBe
      Some("https://github.com/org/repo.git/info/lfs")
    GitLfs.endpointOf("/tmp/repo.git") shouldBe None
    GitLfs.endpointOf("work/a:b/repo") shouldBe None
    GitLfs.endpointOf("C:\\repos\\r.git") shouldBe None
    GitHubHttp.shown("https://u:p@s3.example.com/o?X-Amz-Signature=abc") shouldBe
      "https://s3.example.com/o"
    GitLfs.endpointOf("file:///tmp/repo.git") shouldBe None
  }

  test("should write and read API times") {
    GitHubRemote.formatDate(0, "+0000") shouldBe "1970-01-01T00:00:00Z"
    GitHubRemote.formatDate(1766050200L, "+0900") shouldBe "2025-12-18T18:30:00+09:00"
    GitHubRemote.formatDate(1766050200L, "-0130") shouldBe "2025-12-18T08:00:00-01:30"
    GitHubRemote.parseDate("2025-12-18T08:00:00-01:30") shouldBe (1766050200L, "-0130")
    GitHubRemote.parseDate("2025-12-18T18:30:00+09:00") shouldBe (1766050200L, "+0900")
    GitHubRemote.parseDate("2025-12-18T09:30:00Z") shouldBe (1766050200L, "+0000")
    GitHubRemote.parseDate("1969-12-31T23:59:59.5Z") shouldBe (-1L, "+0000")
    GitHubRemote.parseDate("2000-02-29T00:00:00Z") shouldBe (951782400L, "+0000")
  }

  test("should tell which files gitattributes track with LFS") {
    def lfs(path: String, files: (String, String)*): Boolean = GitAttributes.isLfs(
      path,
      files.toMap.get
    )
    lfs("a/b/big.bin", ".gitattributes" -> "*.bin filter=lfs diff=lfs merge=lfs -text\n") shouldBe
      true
    lfs("big.dat", ".gitattributes" -> "*.bin filter=lfs\n") shouldBe false
    // A pattern with a slash is anchored at its file's folder
    lfs("data/x.csv", ".gitattributes" -> "data/*.csv filter=lfs\n") shouldBe true
    lfs("more/data/x.csv", ".gitattributes" -> "data/*.csv filter=lfs\n") shouldBe false
    lfs("data/x/y/z.csv", ".gitattributes" -> "data/** filter=lfs\n") shouldBe true
    lfs("a/x/y.png", ".gitattributes" -> "**/x/*.png filter=lfs\n") shouldBe true
    // Later lines and deeper files override
    lfs("keep.bin", ".gitattributes" -> "*.bin filter=lfs\nkeep.bin -filter\n") shouldBe false
    lfs(
      "sub/a.bin",
      ".gitattributes"     -> "*.bin filter=lfs\n",
      "sub/.gitattributes" -> "*.bin !filter\n"
    ) shouldBe false
    lfs("sub/a.psd", "sub/.gitattributes" -> "# comment\n\n*.[pP][sS][dD] filter=lfs\n") shouldBe
      true
    // A space, as git lfs track writes it, or in a quoted pattern
    val spaces = "my[[:space:]]file.bin\tfilter=lfs\n\"a b.bin\" filter=lfs\n[z-a].bin filter=lfs\n"
    lfs("my file.bin", ".gitattributes" -> spaces) shouldBe true
    lfs("a b.bin", ".gitattributes" -> spaces) shouldBe true
    lfs("a.bin", ".gitattributes" -> spaces) shouldBe false
    lfs("図　表.psd", ".gitattributes" -> "図　表.psd filter=lfs\n") shouldBe true
    // A folder pattern applies to no file
    lfs("data/a.bin", ".gitattributes" -> "data/ filter=lfs\n") shouldBe false
  }

end GitHubRemoteUnitTest
