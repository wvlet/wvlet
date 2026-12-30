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
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.server.job.ConfigReader
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/**
  * The named locations of `locations.jsonc`: prefixes of remote files that an access policy grants
  *
  * @param paths
  *   the prefix of each location by its name, such as `s3://bucket/sales/`
  * @param identities
  *   the role or the profile that the server reads a location with, by its name
  */
case class LocationConfig(
    paths: Map[String, String] = Map.empty,
    identities: Map[String, LocationIdentity] = Map.empty
)

object LocationConfig:
  val none: LocationConfig = LocationConfig()

  private[server] val keys: Set[String] = Set("path", "role", "externalId", "profile")

  def load(path: String): LocationConfig =
    val p = IOPath.parse(path)
    if !FileSystem.exists(p) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"Locations file not found: ${path}")
    parse(FileSystem.readString(p), path)

  /** Parses the text of a locations file, naming `path` in errors */
  def parse(text: String, path: String = ServerFiles.Locations): LocationConfig =
    val reader = ConfigReader(s"locations file ${path}")
    val top    = reader.parse(text, Set("locations"))
    val all    = top
      .get("locations")
      .fold(Map.empty)(reader.fields(_, "locations", Set.empty))
      .map { (name, body) =>
        val what                              = s"location '${name}'"
        val fields                            = reader.fields(body, what, keys)
        def text(key: String): Option[String] = fields
          .get(key)
          .map(reader.textOf(_, s"the ${key} of ${what}"))
        val identity = LocationIdentity(text("role"), text("externalId"), text("profile"))
        checkRole(reader, what, identity)
        if identity.role.isDefined && identity.profile.isDefined then
          reader.fail(s"${what} has a role and a profile. Choose one")
        val path = text("path").getOrElse(reader.fail(s"${what} needs a path"))
        name -> (path, identity)
      }
    LocationConfig(
      all.map((name, l) => name -> l._1),
      all.collect {
        case (name, (_, i)) if i != LocationIdentity() =>
          name -> i
      }
    )

  end parse

  /** Fails on a role that isn't one, and on an externalId without a role */
  def checkRole(reader: ConfigReader, what: String, identity: LocationIdentity): Unit =
    identity
      .role
      .filterNot(_.matches("arn:aws[a-z-]*:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+"))
      .foreach(r => reader.fail(s"the role of ${what} isn't the ARN of an IAM role: ${r}"))
    if identity.externalId.isDefined && identity.role.isEmpty then
      reader.fail(s"${what} has an externalId, which is for a role")

end LocationConfig
