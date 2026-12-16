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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Name
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.LogWorkspaces
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.runner.TableRows
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import scala.collection.immutable.ListMap

/**
  * `wvlet workspace ls|get|put|rm|log|diff <database> <workspace>`: the files of an L-Store
  * workspace from a shell, one command per read or commit, shared by the JVM, npm, and Native CLIs
  */
class WvletWorkspaceCommand(opts: WvletCliGlobalOption):
  import WvletWorkspaceCommand.*

  @command(description = "Show the usage of workspace commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet workspace (ls|get|put|rm|log|diff) <database path> <workspace> ... " +
      "[--profile <AWS profile>]"
  )

  @command(description = "List a workspace's files as JSON lines")
  def ls(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description = "Only paths that match: * and ? in a folder, ** across, a trailing /")
      glob: Option[String] = None,
      @option(prefix = "--at", description = "The version to list (default: the latest)")
      at: Option[Long] = None,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val w = open(database, profile)
    printLines(w.workspaceFiles(workspace, at.getOrElse(w.pinnedSeq), glob, "ls"))

  @command(description = "Write a workspace file's bytes to standard output or a file")
  def get(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description = "The file's path in the workspace")
      path: String,
      @option(prefix = "-o,--output", description = "Write to this local file")
      output: Option[String] = None,
      @option(prefix = "--at", description = "The version to read (default: the latest)")
      at: Option[Long] = None,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val w          = open(database, profile)
    val (_, bytes) = w.readFile(workspace, path, at.getOrElse(w.pinnedSeq))
    output match
      case Some(o) =>
        FileSystem.writeBytes(IOPath.parse(o), bytes)
      case None =>
        System.out.write(bytes)
        System.out.flush()

  @command(description = "Upload a local file, folder, or glob as one commit")
  def put(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description = "A local file, folder, or glob such as 'out/**/*.json'")
      source: String,
      @option(prefix = "--to", description = "The workspace path or folder (ending in /)")
      to: Option[String] = None,
      @option(prefix = "-m,--message", description = "The commit message")
      message: Option[String] = None,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val w = open(database, profile)
    val r = w.putFiles(workspace, LogWorkspaces.localUploads(source, to.getOrElse("")), message)
    println(
      r.version
        .fold("No file changed")(v =>
          s"Committed version ${v}: ${r.written.size} " + s"written, ${r.unchanged.size} unchanged"
        )
    )

  @command(description = "Remove files and folders (ending in /) as one commit")
  def rm(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @argument(description = "The paths and folders to remove")
      paths: Seq[String] = Nil,
      @option(prefix = "-m,--message", description = "The commit message")
      message: Option[String] = None,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    if paths.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("wvlet workspace rm needs a path")
    val v = open(database, profile).removeFiles(workspace, paths, message)
    println(v.fold("Nothing removed")(v => s"Committed version ${v}"))

  @command(description = "List the commits that changed a workspace as JSON lines, newest first")
  def log(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = printLines(open(database, profile).workspaceLog(workspace, "log"))

  @command(description = "Write the net path changes between two versions as JSON lines")
  def diff(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The workspace: docs, or sales.docs in schema sales")
      workspace: String,
      @option(prefix = "--from", description = "The version to compare from")
      from: Option[Long] = None,
      @option(prefix = "--to", description = "The version to compare to (default: the latest)")
      to: Option[Long] = None,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit =
    val start = from.getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("wvlet workspace diff needs --from <version>: find one with log")
    )
    val w = open(database, profile)
    printLines(w.workspaceChanges(workspace, start, to.getOrElse(w.pinnedSeq), net = true, "diff"))

end WvletWorkspaceCommand

object WvletWorkspaceCommand:
  private def open(database: String, profile: Option[String]): LogWarehouse =
    val root = database.stripSuffix("/")
    new LogWarehouse(root, LogWarehouse.open(root, WvletCatalogCompactCommand.options(profile)))

  // Each row as a JSON line, timestamps as text
  private def printLines(t: MemTable): Unit =
    val fields = t.schema.fields
    val rows   =
      t.scan(ScanSpec())
        .flatMap(b => (0 until b.size).map(b.row))
        .map { r =>
          ListMap.from(
            fields
              .zip(r.toSeq)
              .map { (f, v) =>
                val out =
                  (f.ptype, v) match
                    case (PType.TimestampTz, m: Long) =>
                      ValueOps.formatTimestampTz(m)
                    case _ =>
                      v
                f.name -> out
              }
          )
        }
        .toSeq
    val relationType = DataType.SchemaType(
      None,
      Name.NoTypeName,
      fields.map(f => NamedType(Name.termName(f.name), f.ptype.toDataType)).toList
    )
    if rows.nonEmpty then
      println(TableRows(relationType, rows, rows.size).toJsonLines)

end WvletWorkspaceCommand
