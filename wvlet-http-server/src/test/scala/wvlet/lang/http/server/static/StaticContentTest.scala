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
package wvlet.lang.http.server.static

import wvlet.uni.http.HttpStatus
import wvlet.uni.test.UniTest

import java.nio.file.Files

class StaticContentTest extends UniTest:

  private val folder  = Files.createTempDirectory("static-content-test")
  private val content = StaticContent.fromDirectory(folder.toString)
  Seq("hello.txt" -> "hello\n", "icon.svg" -> "<svg/>", "app.js" -> "export {}").foreach {
    (name, text) =>
      Files.writeString(folder.resolve(name), text)
  }

  test("serve a known file") {
    val resp = content("hello.txt")
    resp.status shouldBe HttpStatus.Ok_200
    resp.contentAsString shouldBe Some("hello\n")
    resp.header("Content-Type") shouldBe Some("text/plain")
  }

  // Browsers never MIME-sniff SVG, so the packaged web UI's vector icon must be served with
  // its proper content type or it renders as a broken image.
  test("serve SVG with image/svg+xml content type") {
    val resp = content("icon.svg")
    resp.status shouldBe HttpStatus.Ok_200
    resp.header("Content-Type") shouldBe Some("image/svg+xml")
  }

  // The server writes the content's own type, so it must be the file's type too: browsers refuse
  // to run the web UI's module scripts sent as application/octet-stream
  test("serve JavaScript as text/javascript in the header and the content") {
    val resp = content("app.js")
    resp.status shouldBe HttpStatus.Ok_200
    resp.header("Content-Type") shouldBe Some("text/javascript")
    resp.content.contentType.map(_.toString) shouldBe Some("text/javascript")
  }

  test("serve files of a folder, but none that a link in it reaches outside") {
    val dir     = Files.createTempDirectory("static-content")
    val folder  = Files.createDirectory(dir.resolve("site"))
    val outside = Files.writeString(dir.resolve("outside.txt"), "outside")
    Files.writeString(folder.resolve("in.txt"), "inside")
    Files.createSymbolicLink(folder.resolve("inner.txt"), folder.resolve("in.txt"))
    Files.createSymbolicLink(folder.resolve("link.txt"), outside)
    val site = StaticContent.fromDirectory(folder.toString)
    site("in.txt").contentAsString shouldBe Some("inside")
    site("inner.txt").contentAsString shouldBe Some("inside")
    site("link.txt").status shouldBe HttpStatus.NotFound_404
  }

  test("404 on missing file") {
    val resp = content("does-not-exist")
    resp.status shouldBe HttpStatus.NotFound_404
  }

  test("403 on path traversal") {
    content("../../etc/passwd").status shouldBe HttpStatus.Forbidden_403
    content("./../etc/passwd").status shouldBe HttpStatus.Forbidden_403
    content("/etc/passwd").status shouldBe HttpStatus.Forbidden_403
    content("foo//bar").status shouldBe HttpStatus.Forbidden_403
  }

  // Pin the NUL-byte rejection. The implementation uses indexOf(0) so the
  // source itself stays ASCII; constructing the NUL char at runtime here
  // keeps the test file ASCII too.
  test("403 on path with embedded NUL byte") {
    val nul = 0.toChar.toString
    content(s"hello${nul}.txt").status shouldBe HttpStatus.Forbidden_403
  }

end StaticContentTest
