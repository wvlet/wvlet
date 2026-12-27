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

import wvlet.lang.api.StatusCode
import wvlet.lang.skill.SkillEnv
import wvlet.uni.io.IO
import wvlet.uni.io.IOPath

/**
  * The base folder of the user's Wvlet files: profiles, sign-ins, JDBC drivers, plugins, and the
  * settings and state of servers. It is `WVLET_HOME`, or `~/.wvlet`. The `.wvlet` folder of a work
  * folder is another one, and stays there
  */
object WvletHome:
  val EnvName: String = "WVLET_HOME"

  def path: String = resolve(SkillEnv.get(EnvName), IO.homeDirectory.path)

  /** Whether `WVLET_HOME` names the folder */
  def isSet: Boolean = SkillEnv.get(EnvName).exists(_.trim.nonEmpty)

  /** The path of a file or folder in the base folder */
  def pathOf(name: String): String = s"${path}/${name}"

  /**
    * The base folder for this value of `WVLET_HOME`. An empty value is the same as none. A relative
    * one fails: it would name another folder in each work folder, such as one that a cloned project
    * brings
    */
  def resolve(value: Option[String], userHome: String): String =
    value
      .filter(_.trim.nonEmpty)
      .fold(s"${userHome}/.wvlet") { v =>
        val folder = IOPath.parse(v)
        if !folder.isAbsolute then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${EnvName} must be an absolute path, but is '${v}'")
        folder.path
      }

end WvletHome
