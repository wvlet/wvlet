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
package wvlet.lang.engine.catalog.lstore

private[catalog] trait RealPathCompat:
  /**
    * The path of the local file or folder at `path` without symbolic links, or None if it's missing
    */
  def realPath(path: String): Option[String]

/** Local paths without symbolic links, so that one file has one name */
private[catalog] object RealPath extends RealPathCompatImpl:
  /** The absolute `path` with the links of its longest existing part followed */
  def of(path: String): String = realPath(path).getOrElse {
    val slash = path.lastIndexOf('/')
    if slash < 0 || path == "/" then
      path
    else
      val parent = of(path.substring(0, slash.max(1)))
      s"${parent.stripSuffix("/")}/${path.substring(slash + 1)}"
  }
