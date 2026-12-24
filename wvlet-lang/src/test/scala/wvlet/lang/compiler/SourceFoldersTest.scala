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

import wvlet.uni.test.UniTest

class SourceFoldersTest extends UniTest:
  test("should list the files that an uncached scan lists") {
    val names   = (f: Seq[VirtualFile]) => f.map(_.path).sorted
    val folders = SourceFolders()
    for
      path <- List("spec/basic", "spec/tpcds", "wvlet-stdlib/module", "spec", "spec/basic/hello.wv")
      _    <- 0 until 2
    do
      names(folders.listSourceFiles(path)) shouldBe names(SourceIO.listSourceFiles(path))
      names(folders.listSourceFilesRecursively(path)) shouldBe
        names(SourceIO.listSourceFilesRecursively(path))
  }

end SourceFoldersTest
