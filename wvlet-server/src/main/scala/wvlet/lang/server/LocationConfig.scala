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
package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.server.job.ConfigReader
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/**
  * The named locations of `locations.jsonc`: prefixes of remote files that an access policy grants
  *
  * @param paths
  *   the prefix of each location by its name, such as `s3://bucket/sales/`
  */
case class LocationConfig(paths: Map[String, String] = Map.empty)

object LocationConfig:
  val none: LocationConfig = LocationConfig()

  def load(path: String): LocationConfig =
    val p = IOPath.parse(path)
    if !FileSystem.exists(p) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"Locations file not found: ${path}")
    parse(FileSystem.readString(p), path)

  /** Parses the text of a locations file, naming `path` in errors */
  def parse(text: String, path: String = ServerFiles.Locations): LocationConfig =
    val reader = ConfigReader(s"locations file ${path}")
    val top    = reader.parse(text, Set("locations"))
    LocationConfig(
      top
        .get("locations")
        .fold(Map.empty)(reader.fields(_, "locations", Set.empty))
        .map { (name, body) =>
          val what   = s"location '${name}'"
          val fields = reader.fields(body, what, Set("path"))
          name ->
            reader.textOf(
              fields.getOrElse("path", reader.fail(s"${what} needs a path")),
              s"the path of ${what}"
            )
        }
    )

end LocationConfig
