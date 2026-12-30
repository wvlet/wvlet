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
package wvlet.lang.runner.engine

import wvlet.lang.access.AccessAudit
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogWarehouse

/**
  * An L-Store database that a server gives all of its clients under one name
  *
  * @param name
  *   its name in lower case
  * @param catalog
  *   the open database, or why it can't be read now. Its name is taken all the same, so that it
  *   never leads to another table meanwhile
  * @param clientRole
  *   the role that clients which read the files by themselves get, narrowed to a table. The server
  *   doesn't use it
  * @param namesWrites
  *   whether the credentials of that role may name the files of a write by what their names start
  *   with, for tables with too many files to name each
  */
case class SharedDatabase(
    name: String,
    root: String,
    catalog: Either[String, LogCatalog],
    clientRole: LocationIdentity = LocationIdentity(),
    namesWrites: Boolean = false
):
  /** The database, for one reader */
  def open: Either[String, LogWarehouse] = catalog.map(c =>
    new LogWarehouse(root, c, alias = Some(name))
  )

/**
  * A `create database '<root>' as <name>` of a client, which `accessControl` has allowed
  *
  * @param ifNotExists
  *   whether a database that is at `root` already is shared, for admins
  */
case class NewSharedDatabase(
    name: String,
    root: String,
    ifNotExists: Boolean,
    principal: Principal,
    accessControl: AccessControl,
    accessAudit: AccessAudit
)

/**
  * The databases that a server shares by name, in every session and flow run. It holds them open,
  * so that a session which attaches them sends no request
  */
trait SharedDatabases:
  /** The databases now, after looking for changes that the operator made to the list */
  def current(): Seq[SharedDatabase]

  /** Creates a database, and adds it to the list. The user who asked for it owns it */
  def create(db: NewSharedDatabase): Unit

object SharedDatabases:
  /** Names that never are databases: catalogs that every server has, and words of `use` */
  private val reservedNames = Set(
    "main",
    "memory",
    "temp",
    "system",
    "information_schema",
    "tpch",
    "tpcds",
    "auto",
    "local",
    "cluster"
  )

  /** Whether `name`, in lower case, can be the name of a shared database */
  def isValidName(name: String): Boolean =
    name.matches("[a-z_][a-z0-9_]*") && !reservedNames(name) && !WvletEngineSession.isDevice(name)

  /**
    * The refusal of a name for a new database. It doesn't tell what has the name, as the user may
    * not know of it
    */
  def nameTaken(name: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(s"A database can't be named ${name}. Choose another name with as <name>")

  /** Why a database can't be read, for users, who needn't know where it is */
  val AskOperator: String = "ask the operator of the server, whose log has the reason"

  /**
    * Attaches the databases to the in-process engines of one profile, and returns the names that
    * lead to them there. A name in `taken`, or that one of the engines has for a schema, keeps its
    * meaning on all of them, so that it has one for the access check and for each engine
    */
  def attach(
      databases: Seq[SharedDatabase],
      sessions: Seq[WvletEngineSession],
      taken: Set[String]
  ): Seq[String] =
    def attachOne(db: SharedDatabase): Boolean =
      if taken(db.name) then
        sessions.head.warnHidden(db.name, "it names a connector or a catalog of the profile")
        false
      else
        // Two first statements at once must not take each other's work for a clash
        sessions.forall(_.hasShared(db.name)) ||
        sessions
          .head
          .sharingLock
          .synchronized {
            val isFree = sessions.forall(_.canShare(db.name))
            if isFree then
              sessions.foreach(_.share(db))
            isFree
          }
    databases.filter(attachOne).map(_.name)

end SharedDatabases
