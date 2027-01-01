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
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/** Folders of a test class, which are deleted after its tests */
trait TestFolders extends UniTest:
  private var folders = List.empty[IOPath]

  protected def newTempFolder(prefix: String): IOPath =
    val dir = FileSystem.createTempDirectory(prefix = prefix)
    deleteAfterAll(dir)
    dir

  protected def deleteAfterAll(dir: IOPath): Unit = folders = dir :: folders

  override protected def afterAll: Unit =
    try folders.foreach(FileSystem.deleteRecursively(_))
    finally super.afterAll

end TestFolders
