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
package wvlet.lang.compiler.remote

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException

/**
  * Whether the DuckDB connections of this process may open files, local or remote. A server turns
  * it off before it runs any query, since raw SQL and table functions name files that
  * [[RemoteAccess]] never sees.
  *
  * DuckDB's `allowed_directories` can't stand in for the prefixes a server allows: DuckDB follows
  * redirects out of them, and a temporary S3 secret sends an allowed bucket to any host.
  */
object DuckDBFileAccess:
  @volatile
  private var allowed: Boolean = true

  /** Whether DuckDB may open files in this process */
  def isAllowed: Boolean = allowed

  /** Set whether DuckDB may open files, as a server does at startup */
  def setProcessAllowed(isAllowed: Boolean): Unit = allowed = isAllowed

  /**
    * Statements that keep a DuckDB database from opening files, for all of its sessions, until it
    * is closed. Extensions must be loaded before them
    */
  val lockStatements: Seq[String] = Seq(
    // Else DuckDB can use the credentials stored in the home folder
    "set allow_persistent_secrets = false",
    // DuckDB keeps its temp directory open to queries, so spilling to disk has to go too
    "set temp_directory = ''",
    "set enable_external_access = false",
    "set lock_configuration = true"
  )

  /** Lock a database opened for queries, running the statements with `execute`, unless allowed */
  def lock(execute: String => Unit): Unit =
    if !allowed then
      lockStatements.foreach(execute)

  /** PERMISSION_DENIED for a DuckDB error that the lock caused, if it is one */
  def deniedError(e: Throwable): Option[WvletLangException] = Option(e.getMessage)
    .filter { m =>
      !allowed && (
        m.contains("disabled by configuration") || m.contains("disabled through configuration") ||
          m.contains("configuration has been locked")
      )
    }
    .map { m =>
      StatusCode
        .PERMISSION_DENIED
        .newException(
          "DuckDB opens no files, loads no extensions, and keeps its settings on this server: " +
            "read files with the wvlet engine, or start the server with --duckdb-external-access. " +
            UrlRedaction.redact(m),
          e
        )
    }

end DuckDBFileAccess
