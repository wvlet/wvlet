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
package wvlet.lang.compiler

import wvlet.uni.io.FileSystem

import scala.scalajs.js

class SourceIOLinkTest extends TestFolders:
  test("should see an edit of a linked file, and a link to another file") {
    val fs   = js.Dynamic.global.process.getBuiltinModule("fs")
    val dir  = newTempFolder("source-io-links")
    val file = dir / "a.wv"
    val link = dir / "link.wv"
    FileSystem.writeString(file, "select 1")
    fs.symlinkSync(file.path, link.path)
    val linkedAt               = fs.lstatSync(link.path).mtimeMs.asInstanceOf[Double].toLong
    def setTime(t: Long): Unit =
      val seconds = t / 1000.0
      fs.utimesSync(file.path, seconds, seconds)
    setTime(linkedAt - 60000L)
    SourceIO.lastUpdatedAt(link.path) shouldBe linkedAt
    setTime(linkedAt + 60000L)
    // The seconds are a double, so the last millisecond may be lost
    (SourceIO.lastUpdatedAt(link.path) - linkedAt - 60000L).abs <= 1L shouldBe true
    FileSystem.delete(file)
    SourceIO.lastUpdatedAt(link.path) shouldBe 0L
  }

end SourceIOLinkTest
