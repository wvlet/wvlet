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
package wvlet.lang.cli

import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString

/**
  * The commands of `wvlet server start` that every CLI has. Its groups, such as `wvlet server job`,
  * are in `WvletCli.serverGroups`
  */
trait WvletServerCommands:

  @command(description =
    "Upload the project (wvlet.json and its .wv/.sql files) to the server as a new revision"
  )
  def deploy(server: WvletProjectServerOption, opt: WvletDeployOption): Unit = WvletProjectCommand
    .deploy(server, opt)

  @command(description = "Sign in to the server with its identity provider")
  def login(server: WvletProjectServerOption): Unit =
    val url = server.baseUri
    val me = ServerLogin.login(url, msg => println(msg), server.reach(ServerLogin.loginConfig(url)))
    println(s"Signed in to ${url} as ${WvletCliCommands.describe(me)}")

  @command(description = "Forget the sign-in to the server")
  def logout(server: WvletProjectServerOption): Unit =
    val url = server.baseUri
    if ServerLogin.logout(url) then
      println(s"Signed out of ${url}")
    else
      println(s"Not signed in to ${url}")

  @command(description = "Show who the server takes you for")
  def whoami(server: WvletProjectServerOption): Unit =
    val (url, token) = server.endpoint
    println(WvletCliCommands.describe(server.reach(ServerLogin.whoAmI(url, token))))

  @command(description =
    "Show what you used on the server each day, or your org if you administer it"
  )
  def usage(
      server: WvletProjectServerOption,
      @option(prefix = "--from", description = "First day in UTC (default: 6 days before --to)")
      from: Option[String] = None,
      @option(prefix = "--to", description = "Last day in UTC (default: today)")
      to: Option[String] = None
  ): Unit =
    val (url, token) = server.endpoint
    val fields       = from.map("from" -> JSONString(_)).toSeq ++ to.map("to" -> JSONString(_))
    val answer       = server.reach(ServerHttpApi.post(url, token, "/v1/usage", JSONObject(fields)))
    WvletCliCommands.usageLines(answer).foreach(println)

end WvletServerCommands

/** `wvlet server start` of the npm and Native CLIs */
class WvletServerCoreCommand(opts: WvletCliGlobalOption) extends WvletServerCommands
