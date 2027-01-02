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

import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path
import java.nio.file.attribute.FileTime

class SourceIOLinkTest extends TestFolders:
  test("should see an edit of a linked file, and a link to another file") {
    val dir              = Path.of(newTempFolder("source-io-links").path)
    val file             = Files.writeString(dir.resolve("a.wv"), "select 1")
    val link             = Files.createSymbolicLink(dir.resolve("link.wv"), file.toAbsolutePath)
    val linkedAt         = Files.getLastModifiedTime(link, LinkOption.NOFOLLOW_LINKS).toMillis
    def setTime(t: Long) = Files.setLastModifiedTime(file, FileTime.fromMillis(t))
    setTime(linkedAt - 60000L)
    SourceIO.lastUpdatedAt(link.toString) shouldBe linkedAt
    setTime(linkedAt + 60000L)
    SourceIO.lastUpdatedAt(link.toString) shouldBe linkedAt + 60000L
    Files.delete(file)
    SourceIO.lastUpdatedAt(link.toString) shouldBe 0L
  }

end SourceIOLinkTest
