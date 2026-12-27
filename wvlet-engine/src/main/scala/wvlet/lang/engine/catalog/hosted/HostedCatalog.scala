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
package wvlet.lang.engine.catalog.hosted

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.distributed.SinkTarget
import wvlet.lang.engine.vector.Schema

/**
  * A catalog that a service hosts, whose tables the engine reads as `<name>.<schema>.<table>`. It
  * answers which file holds a table's metadata and how to reach it; the engine reads the files as
  * it reads those of any remote table. Nothing is asked of the service until a query names it
  */
trait HostedCatalog extends AutoCloseable:
  /** The connector's name, the first part of its tables' names */
  def name: String

  /** What the service is, for messages, such as `Iceberg REST catalog` */
  def kind: String

  /** The schema of `<name>.<table>` */
  def defaultSchema: String

  def schemas: Seq[String]
  def tables(schema: String): Seq[String]

  /** The current version of a table, as table `as` of the engine; None when it doesn't exist */
  def find(schema: String, table: String, as: String): Option[ParquetSource]

  /** The columns of the current version of a table */
  def columns(schema: String, table: String): Option[Schema]

  /** What writes the tables. Fails when this catalog, or this process, takes no writes */
  def writer: HostedTableWriter = throw HostedCompileCatalog.readOnly(this)

/** Writes the tables of a [[HostedCatalog]], each call as one commit of the catalog */
trait HostedTableWriter:
  /** A table with no rows; with `replace`, in place of an existing one */
  def create(schema: String, table: String, columns: Schema, replace: Boolean): Unit

  /**
    * Replaces the columns and rows of a table, or creates it with them. `reads` are the table
    * versions that the rows were made from: it fails with `COMMIT_CONFLICT` if they include one of
    * this table, and the table changed since
    */
  def replace(
      schema: String,
      table: String,
      columns: Schema,
      batches: Seq[Batch],
      reads: Seq[TableRead] = Nil
  ): Unit

  /** Creates a table with rows; false, writing nothing, when there is one by the time it commits */
  def createWith(schema: String, table: String, columns: Schema, batches: Seq[Batch]): Boolean

  /** Adds rows in the shape of the table's columns; a missing table is created with them */
  def append(schema: String, table: String, columns: Schema, batches: Seq[Batch]): Unit

  /**
    * Why a query's tasks can't write the files of table `schema`.`table`; None when [[fileTarget]]
    * takes them
    */
  def whyNotInTasks(schema: String, table: String): Option[String]

  /**
    * The target of the write `writeId`, for a table that [[whyNotInTasks]] allows. It replaces the
    * table, adds to it with `append`, or with `ifNotExists` only creates it. `reads` gives, once
    * the query ran, the table versions it read, as in [[replace]]
    */
  def fileTarget(
      schema: String,
      table: String,
      writeId: String,
      append: Boolean,
      ifNotExists: Boolean,
      reads: () => Seq[TableRead] = () => Nil
  ): HostedTarget

  /** Removes a table from the catalog; false when there is none. Its files are the catalog's */
  def drop(schema: String, table: String): Boolean

end HostedTableWriter

/** A table of a [[HostedCatalog]], as the target of one write */
trait HostedTarget extends SinkTarget:
  /** Whether the write failed because it only creates the table, which another writer did first */
  def lostToCreator: Boolean

/** A table of a hosted catalog as a query reads it, at one metadata file */
class HostedTable(
    name: String,
    path: String,
    s3: S3Settings,
    val read: HostedRead,
    cacheFooters: Boolean = false,
    fileScans: Boolean = true,
    perQuery: Boolean = false
) extends ParquetSource(
      name,
      path,
      cacheFooters,
      s3 = s3,
      perQuery = perQuery,
      remoteFileScans = fileScans
    ):
  override def forQuery(cacheFooters: Boolean, fileScans: Boolean): HostedTable = HostedTable(
    name,
    path,
    s3,
    read,
    cacheFooters,
    fileScans,
    perQuery = true
  )

/**
  * The metadata file of table `<catalog>.<schema>.<table>` that a query read, and its current
  * snapshot, if it has one
  */
case class HostedRead(table: String, metadata: String, snapshotId: Option[Long]) extends TableRead

object HostedCatalog:
  /** The schema of `<name>.<table>`: the connector's `schema` */
  def defaultSchemaOf(c: ConnectorConfig): String = c.schema.getOrElse("default")

  /** The catalog that connector `c` describes. No request is sent */
  def of(c: ConnectorConfig): HostedCatalog =
    c.`type`.toLowerCase match
      case ConnectorConfig.IcebergRest =>
        IcebergRestTables.of(c)
      case ConnectorConfig.Unity =>
        UnityTables.of(c)
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Connector '${c.name}' of type ${other} is not a catalog")
