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
package wvlet.lang.oltp

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/** Fresh folders under target/ for tests */
object OltpTestDirs:
  def newDir(prefix: String): IOPath =
    val base = IOPath.of("target", "oltp-test")
    FileSystem.createDirectoryIfNotExists(base)
    FileSystem.createTempDirectory(prefix, Some(base))

  /**
    * The bytes of a file. `FileSystem.readBytes` needs an array of 8 times its size on Scala
    * Native, and a log segment has 4 MB from the start
    */
  def readFile(path: IOPath): Array[Byte] =
    val in = FileSystem.readStream(path)
    try in.readAllBytes()
    finally in.close()
