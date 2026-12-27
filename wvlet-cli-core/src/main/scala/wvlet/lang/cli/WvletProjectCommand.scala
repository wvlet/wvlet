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

import wvlet.lang.api.v1.project.ProjectApi.ProjectRevisionInfo
import wvlet.lang.runner.connector.DeployOptions
import wvlet.lang.runner.connector.ProjectClient
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

import wvlet.lang.engine.vector.ValueOps

/**
  * The `wvlet project` group, shared by the JVM, npm, and Native CLIs: lists the projects deployed
  * to a wvlet server and their revisions, rolls a project back to an older revision, and starts
  * runs of its flows
  */
class WvletProjectCommand(opts: WvletCliGlobalOption):

  @command(description = "Show the usage of project commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet project list | revisions [--project name] | rollback <revision> [--project name]" +
      " | run <flow> [--project name] (with --server <url> or -p <profile>)"
  )

  @command(description = "List the projects deployed to the server")
  def list(server: WvletProjectServerOption): Unit =
    WvletProjectCommand.withClient(server) { client =>
      val projects = client.listProjects
      if projects.isEmpty then
        println("No projects are deployed")
      projects.foreach { p =>
        val active = p.activeRevision.map(r => s"revision ${r}").getOrElse("no active revision")
        println(s"${p.name}\t${active}\tlatest ${p.latestRevision}")
      }
    }

  @command(description = "List a project's revisions, newest first")
  def revisions(
      server: WvletProjectServerOption,
      @option(prefix = "--project", description = "Project name (default: the name in wvlet.json)")
      project: Option[String] = None
  ): Unit =
    WvletProjectCommand.withClient(server) { client =>
      client
        .listRevisions(server.projectName(project))
        .foreach(r => println(WvletProjectCommand.describe(r)))
    }

  @command(description = "Make an older revision active again")
  def rollback(
      server: WvletProjectServerOption,
      @argument(description = "The revision to activate")
      revision: Int,
      @option(prefix = "--project", description = "Project name (default: the name in wvlet.json)")
      project: Option[String] = None
  ): Unit =
    WvletProjectCommand.withClient(server) { client =>
      val r = client.activate(server.projectName(project), revision)
      println(s"Activated ${r.project} revision ${r.revision}")
    }

  @command(description = "Start a run of a flow of the project's active revision on the server")
  def run(
      server: WvletProjectServerOption,
      @argument(description = "Flow to run: a name or a flow call like \"F(segment = 'a')\"")
      flow: String,
      @option(prefix = "--project", description = "Project name (default: the name in wvlet.json)")
      project: Option[String] = None
  ): Unit =
    WvletProjectCommand.withClient(server) { client =>
      println(client.startRun(server.projectName(project), flow).message)
    }

end WvletProjectCommand

object WvletProjectCommand:
  /** Run `body` with a client of the server the options name */
  def withClient[U](server: WvletProjectServerOption)(body: ProjectClient => U): U =
    val (url, token) = server.endpoint
    val client       = ProjectClient(url, token)
    try body(client)
    finally client.close()

  /** Upload the project of `server` as its next revision, and print the result */
  def deploy(server: WvletProjectServerOption, opt: WvletDeployOption): ProjectRevisionInfo =
    val project = server.project
    val options = DeployOptions(
      gitCommit = opt.commit.orElse(ProjectClient.detectGitCommit(project.root)),
      deployer = opt.deployer.orElse(ProjectClient.detectDeployer),
      message = opt.message,
      activate = !opt.noActivate
    )
    val r      = withClient(server)(_.deploy(project, options))
    val commit = r.gitCommit.map(c => s" (commit ${c.take(12)})").getOrElse("")
    val state  =
      if r.active then
        "active"
      else
        "stored, not active"
    println(
      s"Deployed ${r.project} revision ${r.revision}${commit}: ${r.fileCount} files, ${state}"
    )
    r

  /** One line of `wvlet project revisions` */
  def describe(r: ProjectRevisionInfo): String =
    val marker =
      if r.active then
        "*"
      else
        " "
    val fields = List(
      Some(s"${marker} ${r.revision}"),
      Some(utcTime(r.createdAtMillis)),
      r.gitCommit.map(_.take(12)),
      r.deployer.map(d => s"by ${d}"),
      r.runAs.map(a => s"runAs ${a}"),
      Some(s"${r.fileCount} files"),
      r.message
    )
    fields.flatten.mkString("\t")

  /** `yyyy-MM-dd HH:mm:ss UTC` without java.time, which the npm and Native CLIs lack */
  def utcTime(millis: Long): String =
    s"${ValueOps.formatTimestamp(Math.floorDiv(millis, 1000L) * 1_000_000L)} UTC"

end WvletProjectCommand
