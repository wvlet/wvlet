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

import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.auth.ApiKeyAuthenticator

/** The users of a test server, as its settings files and its clients name them */
object ServerTestUsers:
  def keyOf(user: String): String = s"${user}-key-0123456789"

  /** The entry of a user in `api-keys.json` */
  def apiKey(key: String, user: String, org: String = "acme", admin: Boolean = false): String =
    s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(key)}", "user": "${user}", "org": "${org}",
       | "admin": ${admin}}""".stripMargin

  /** The text of `api-keys.json` with these entries */
  def apiKeys(entries: String*): String = entries.mkString("""{"keys": [""", ",\n", "]}")

  /**
    * The text of `api-keys.json` for users and their orgs, with `keyOf` as keys. `root` is an admin
    */
  def apiKeysOf(users: (String, String)*): String = apiKeys(
    users.map((user, org) => apiKey(keyOf(user), user, org, admin = user == "root"))*
  )

  /** Runs `body` with a client that sends `key` */
  def withRpc[U](baseUri: String, key: Option[String])(body: FrontendRPC.RPCSyncClient => U): U =
    val rpc = WvletServerClient.newRPCClient(baseUri, key)
    try body(rpc)
    finally rpc.close()

end ServerTestUsers
