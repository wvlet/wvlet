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
import wvlet.lang.compiler.WvletHome
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.log.LogSupport

import java.io.IOException
import java.nio.file.Files
import java.nio.file.Path

/**
  * Where a server keeps what it runs and records: deployed projects and jobs. Unless `projectsDir`
  * and `jobsDir` name other folders, they are in [[WvletHome]], in a folder for each work folder,
  * so that servers with different work folders share neither. The server reads none of it from the
  * work folder
  */
object ServerState extends LogSupport:
  /** The folder in [[WvletHome]] */
  val Folder: String = "server-state"

  val Projects: String = "projects"
  val Jobs: String     = "jobs"

  /** The folder of the state of servers with this work folder, however its path is written */
  def folderOf(workDir: String): String = s"${WvletHome.pathOf(Folder)}/${nameOf(workDir)}"

  private def nameOf(workDir: String): String =
    val path = realPath(Path.of(workDir))
    val name = Option(path.getFileName).fold("root")(_.toString)
    // The name is for people, and the hash of the path tells the folders apart
    s"${name.replaceAll("[^A-Za-z0-9._-]", "_").take(40)}-${Encoding
        .sha256(path.toString)
        .take(32)}"

  private def realPath(p: Path): Path =
    try
      p.toRealPath()
    catch
      case _: IOException =>
        p.toAbsolutePath.normalize

  /**
    * Creates the folders that no setting names, and logs where the state is, and which folders of
    * the work folder the server doesn't read
    */
  def prepare(config: WvletServerConfig): Unit =
    val folders = Seq(
      ("projectsDir", Projects, config.projectsDir, Path.of(config.resolvedProjectsDir)),
      ("jobsDir", Jobs, config.jobsDir, Path.of(config.resolvedJobsDir))
    )
    folders.foreach { (setting, name, chosen, dir) =>
      if chosen.isEmpty then
        create(setting, dir)
        val inWork = Path.of(config.workDir, ".wvlet", name).toAbsolutePath.normalize
        if Files.exists(inWork) && realPath(inWork) != realPath(dir) then
          warn(
            s"Not reading ${inWork}: the server keeps its ${name} in ${dir}. If your own server " +
              s"wrote that folder, stop the server and replace ${dir} with it, or name it in " +
              s"${setting} of server.jsonc"
          )
    }
    config.stateStore match
      case Some(uri) =>
        val (projects, jobs) = (folders.head._4, folders.last._4)
        val local            =
          FileProjectRecords(projects.toString)
            .projects
            .map(p => projects.resolve(p).resolve("revisions")) ++
            Seq(jobs.resolve(WvletServer.TokenFile), jobs.resolve("store"))
        val unread = local.filter(Files.exists(_))
        if unread.nonEmpty then
          warn(
            s"Not reading ${unread.mkString(", ")}: the server keeps its state in ${uri}. Deploy " +
              "projects and make tokens again if they aren't there yet"
          )
        info(
          s"Server state: ${uri}, with copies and logs in ${folders.map(_._4).mkString(" and ")}"
        )
      case None =>
        info(s"Server state: ${folders.map(_._4).mkString(" and ")}")

  end prepare

  private def create(setting: String, dir: Path): Unit =
    def fail(why: String) =
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The server can't write its state to ${dir} (${why}). Let its user write there, or name " +
            s"another folder in ${setting} of server.jsonc"
        )
    try
      Files.createDirectories(dir)
    catch
      case e: IOException =>
        fail(e.toString)
    if !Files.isWritable(dir) then
      fail("no permission")

end ServerState
