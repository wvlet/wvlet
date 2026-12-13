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
package wvlet.lang.compiler.udf

import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode

/**
  * Which user code (user-defined functions) queries of this process may run
  *
  * @param enabled
  *   the master switch for every user-defined function, host-registered ones included: on for the
  *   command line and the language bindings, off for a server
  * @param allowedDirs
  *   folders that script functions (`= native '<path>'`) must be in, after symlinks; relative ones
  *   are relative to the current folder. None allows no script
  * @param env
  *   names of environment variables passed to scripts, which otherwise see only a fixed PATH and
  *   LANG
  * @param launcher
  *   a command and arguments that scripts run under, such as an OS sandbox; empty runs them
  *   directly
  * @param timeoutMillis
  *   how long a script may take for one batch of rows
  * @param maxOutputBytes
  *   how many bytes a script may write for one batch of rows
  * @param maxProcesses
  *   how many script processes one statement may run at once
  * @param readOnlyScripts
  *   whether a script, and every folder from its allowed folder down to it, must not be writable by
  *   this process's user, so that a query can't plant one: on for a server
  */
case class UdfPolicy(
    enabled: Boolean = true,
    allowedDirs: Seq[String] = Nil,
    env: Seq[String] = Nil,
    launcher: Seq[String] = Nil,
    timeoutMillis: Long = 60000,
    maxOutputBytes: Long = 64L * 1024 * 1024,
    maxProcesses: Int = 8,
    readOnlyScripts: Boolean = false
):
  def withEnabled(enabled: Boolean): UdfPolicy          = copy(enabled = enabled)
  def withAllowedDirs(dirs: Seq[String]): UdfPolicy     = copy(allowedDirs = dirs)
  def withEnv(names: Seq[String]): UdfPolicy            = copy(env = names)
  def withLauncher(command: Seq[String]): UdfPolicy     = copy(launcher = command)
  def withTimeoutMillis(millis: Long): UdfPolicy        = copy(timeoutMillis = millis)
  def withMaxOutputBytes(bytes: Long): UdfPolicy        = copy(maxOutputBytes = bytes)
  def withMaxProcesses(n: Int): UdfPolicy               = copy(maxProcesses = n)
  def withReadOnlyScripts(b: Boolean): UdfPolicy        = copy(readOnlyScripts = b)
  def scriptsAllowed: Boolean                           = enabled && allowedDirs.nonEmpty
  private def intersect(a: Seq[String], b: Seq[String]) = a.filter(b.contains)

  /**
    * A policy allowing only what both this and `other` allow. Of two launchers, this one's is kept,
    * as one launcher can't be told stricter than another
    */
  def stricter(other: UdfPolicy): UdfPolicy = UdfPolicy(
    enabled = enabled && other.enabled,
    allowedDirs = intersect(allowedDirs, other.allowedDirs),
    env = intersect(env, other.env),
    launcher =
      if launcher.nonEmpty then
        launcher
      else
        other.launcher
    ,
    timeoutMillis = timeoutMillis.min(other.timeoutMillis),
    maxOutputBytes = maxOutputBytes.min(other.maxOutputBytes),
    maxProcesses = maxProcesses.min(other.maxProcesses),
    readOnlyScripts = readOnlyScripts || other.readOnlyScripts
  )

end UdfPolicy

object UdfPolicy:
  /** For a process running its own user's code: the command line and the language bindings */
  val default: UdfPolicy = UdfPolicy()

  /** For a server, which runs queries of others: no user code */
  val server: UdfPolicy = UdfPolicy(enabled = false, readOnlyScripts = true)

  /**
    * For a server whose operator allows scripts in `allowedDirs` (`wvlet server --allow-udf-dir`):
    * only those scripts, which the server's user must not be able to write. Without folders, no
    * user code runs
    */
  def serverWith(
      allowedDirs: Seq[String],
      env: Seq[String] = Nil,
      launcher: Seq[String] = Nil
  ): UdfPolicy =
    if allowedDirs.isEmpty then
      server
    else
      UdfPolicy(allowedDirs = allowedDirs, env = env, launcher = launcher, readOnlyScripts = true)

  /** The words of a `--udf-launcher` command, split at spaces */
  def launcherWords(command: Option[String]): Seq[String] = command
    .toSeq
    .flatMap(_.trim.split("\\s+"))
    .filter(_.nonEmpty)

  /** Wvlet type names that user-defined functions take and return */
  val typeNames: Seq[String] = Seq(
    "boolean",
    "int",
    "long",
    "double",
    "string",
    "date",
    "timestamp"
  )

  @volatile
  private var processPolicy: UdfPolicy = default

  // Set once restrictProcess ran: only restrictProcess may change the policy after
  private var restricted = false

  /** The policy in effect */
  def current: UdfPolicy = processPolicy

  /**
    * Set the process's policy at startup, as the command line does from its options. Not after
    * [[restrictProcess]], and it never turns `enabled` back on
    *
    * @throws wvlet.lang.api.WvletLangException
    *   PERMISSION_DENIED when the policy was restricted
    */
  def configureProcess(p: UdfPolicy): Unit = synchronized {
    if restricted then
      throw StatusCode
        .PERMISSION_DENIED
        .newException("The user-defined function policy of this process is restricted")
    processPolicy = p.withEnabled(p.enabled && processPolicy.enabled)
  }

  /**
    * Make the process's policy at least as strict as `p`, as a server does at startup before any
    * query runs. Nothing loosens it again, so a session or a query can't undo it
    */
  def restrictProcess(p: UdfPolicy): Unit = synchronized {
    restricted = true
    processPolicy = processPolicy.stricter(p)
  }

  /**
    * Set the process's policy and lock it, as a server does at startup before any query runs: the
    * first call sets `p`, and later ones, like [[restrictProcess]], only make it stricter
    */
  def lockProcess(p: UdfPolicy): Unit = synchronized {
    processPolicy =
      if restricted then
        processPolicy.stricter(p)
      else
        p
    restricted = true
  }

  /** Reset the process's policy, for tests only */
  private[lang] def resetProcessPolicyForTest(p: UdfPolicy = default): Unit = synchronized {
    restricted = false
    processPolicy = p
  }

  /** Fail with PERMISSION_DENIED when this process runs no user-defined function */
  def checkEnabled(functionName: String): Unit =
    if !processPolicy.enabled then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(
          s"User-defined function ${functionName} is not allowed: user-defined functions are " +
            "disabled in this process (udf.enabled = false)"
        )

  /**
    * Fail with PERMISSION_DENIED when this process runs no script function: until a folder is
    * allowed with `--allow-udf-dir`
    */
  def checkScriptsAllowed(
      functionName: String,
      at: SourceLocation = SourceLocation.NoSourceLocation
  ): Unit =
    checkEnabled(functionName)
    if !processPolicy.scriptsAllowed then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(
          s"Script function ${functionName} is not allowed: scripts run only from folders " +
            "allowed with --allow-udf-dir <dir>",
          at
        )

end UdfPolicy
