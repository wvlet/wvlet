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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.distributed.TableTarget
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetFilter

/**
  * The keys of rows that a keyed write inserts because it found no row with them, as values of the
  * table's `columns`. A key with a NULL is only among them when the write matches NULL to NULL
  */
case class InsertedKeys(columns: Seq[String], values: Set[Seq[Any]])

/**
  * Persistent tables that outlive an engine session, which `create table`, `save to`, `append to`,
  * `delete`, and `alter table` write through.
  *
  * Table keys follow the engine session's naming: `t` for a table of the default schema, and `s.t`
  * for table t of schema s.
  */
trait Warehouse:
  /** The schemas, the default schema included */
  def schemas: Seq[String]

  /** Whether the schema exists; the default schema always does */
  def hasSchema(name: String): Boolean

  /** Creates the schema unless it exists */
  def createSchema(name: String): Unit

  /** Removes a schema that holds no tables */
  def dropSchema(name: String): Unit

  /** Every table of the warehouse, by key */
  def tables: Seq[WarehouseTable]

  /** Whether table `key` exists */
  def exists(key: String): Boolean

  /** Table `key`, whether or not it exists */
  def table(key: String): WarehouseTable

  /** A new table with no rows, or (with `replace`) one that replaces an existing table */
  def create(
      key: String,
      schema: Schema,
      properties: Map[String, String],
      replace: Boolean
  ): WarehouseTable

  /**
    * Replaces every row (creating the table when there is none). `reads` are the table versions
    * that `batches` were made from: a warehouse that detects conflicts fails if they include one of
    * this table, and the table changed since
    */
  def replace(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String] = Map.empty,
      reads: Seq[TableRead] = Nil
  ): WarehouseTable

  /**
    * A new table with the rows `batches`. It fails with `COMMIT_CONFLICT` if another writer made
    * the table first
    */
  def createWith(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String] = Map.empty
  ): WarehouseTable

  /**
    * Replaces the rows of table `key` with `batches`, made from the rows of its registered table
    * with other columns. A warehouse that detects conflicts fails if the table changed since those
    * were read, at `reads`
    */
  def rewrite(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String],
      reads: Seq[TableRead]
  ): WarehouseTable = replace(key, schema, batches, properties, reads)

  /** Removes every row, keeping the columns */
  def removeRows(key: String, schema: Schema): WarehouseTable = replace(key, schema, Nil)

  /** Adds rows already cast to the table schema */
  def append(key: String, schema: Schema, batches: Seq[Batch]): WarehouseTable

  /**
    * Adds rows that a keyed write inserts because no row in [[parts]] has their keys, already cast
    * to the table schema. `filter` is implied by those keys; a warehouse that can tell fails when a
    * concurrent write added rows it may match, as they may have the keys. One that reads the files
    * that others added compares `inserted` instead
    */
  def insertUnmatched(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      filter: Option[ParquetFilter],
      reads: Seq[TableRead] = Nil,
      inserted: Option[InsertedKeys] = None
  ): WarehouseTable = append(key, schema, batches)

  /**
    * Adds rows whose unique keys aren't in table `key` at `reads`, already cast to the table
    * schema. There is one of `filters` per unique key, as for [[insertUnmatched]]
    */
  def appendUnique(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      filters: Seq[Option[ParquetFilter]],
      reads: Seq[TableRead]
  ): WarehouseTable = insertUnmatched(key, schema, batches, None, reads)

  /**
    * A statement of a transaction block changed no row of table `key`, whose [[parts]] it read. A
    * warehouse that commits blocks makes the block conflict with a concurrent write that may add a
    * row the statement would have changed. `filter` is as in [[replaceFiles]]
    */
  def changedNothing(key: String, filter: Option[ParquetFilter]): Unit = ()

  /**
    * Replaces only `files` (from [[parts]]) with `batches`, already cast to the table schema, in
    * one commit: a copy-on-write update or delete. `filter` is implied by the rows the statement
    * changes; a warehouse that knows the statistics of its files may let a concurrent write of
    * files that can't hold such rows commit before it. `reads` are those given to [[parts]].
    * `inserted` are the keys of the rows that a keyed write adds, as for [[insertUnmatched]]
    */
  def replaceFiles(
      key: String,
      schema: Schema,
      files: Seq[String],
      batches: Seq[Batch],
      filter: Option[ParquetFilter] = None,
      reads: Seq[TableRead] = Nil,
      inserted: Option[InsertedKeys] = None
  ): WarehouseTable

  /**
    * The version of table `key` that a statement starting now reads, to give to [[parts]] and to
    * the write of what it found. None for a warehouse that detects no conflicts, or no such table
    */
  def readNow(key: String): Option[TableRead] = None

  /**
    * The table's data files as parts that read with the table's schema, and a function that closes
    * them. With `filter`, a warehouse may leave out files whose statistics show they hold no row it
    * keeps. `reads` are the table versions that the statement's rows were made from: a warehouse
    * that detects conflicts lists this table's files at the one it was read at, so that a write of
    * them fails if a change since then may matter to it
    */
  def parts(
      key: String,
      schema: Schema,
      filter: Option[ParquetFilter] = None,
      reads: Seq[TableRead] = Nil
  ): (Seq[WarehousePart], () => Unit)

  /**
    * Schema changes that keep each column's values, and table properties. `rows` gives the table's
    * rows in the altered shape, for a warehouse that rewrites the data on a column change; without
    * `rewriteFiles`, a warehouse that reads its files by column id commits only the new schema.
    * `reads` is the version of the table that the changes were made for
    */
  def alter(
      key: String,
      changes: Seq[TableAlteration],
      rows: () => Seq[Batch],
      rewriteFiles: Boolean = true,
      reads: Seq[TableRead] = Nil
  ): WarehouseTable

  /** Moves table `key` to `to`, both keys of this warehouse */
  def rename(key: String, to: String): WarehouseTable

  /** Deletes table `key` and its data */
  def drop(key: String): Unit

  /**
    * Why the workers of a cluster can't write the files of rows that replace those of table `key`,
    * or with `append` are added to them
    */
  def whyNotOnWorkers(key: String, append: Boolean): Option[String]

  /**
    * The target of the write `writeId` to table `key`, for a write that [[whyNotOnWorkers]] allows.
    * Without `append`, it replaces the table and sets `properties`, or creates it. With
    * `mustBeNew`, it only creates it. `reads` gives, once the query ran, the table versions it
    * read, as in [[replace]]
    */
  def writeTarget(
      key: String,
      writeId: String,
      append: Boolean,
      properties: Map[String, String],
      mustBeNew: Boolean = false,
      reads: () => Seq[TableRead] = () => Nil
  ): TableTarget

  /**
    * Called before a write to the registered table `key`: the table to register again, for a
    * warehouse whose [[refresh]] doesn't return the tables that other writers changed
    */
  def writeTo(key: String): Option[WarehouseTable] = None

  /**
    * Called before each statement: the tables that other writers changed since the last call, to
    * register again, and the keys of the tables they dropped. A warehouse whose tables re-read
    * their files on their own returns nothing
    */
  def refresh(): (Seq[WarehouseTable], Seq[String]) = (Nil, Nil)

end Warehouse

object Warehouse:
  /**
    * Whether two names of a schema or table are the same, as access control compares them. Not
    * `equalsIgnoreCase`, which also takes letters such as `ſ` and `s` for the same: a name that the
    * policy takes for a new table would reach an existing one
    */
  def sameName(a: String, b: String): Boolean = a.toLowerCase == b.toLowerCase

  /** A warehouse of Apache Iceberg tables in the folder `root` */
  def apply(root: String): Warehouse = IcebergWarehouse(root)

/** The version of a warehouse table that a query read, as the warehouse that made it knows it */
trait TableRead

/** A table of a [[Warehouse]] */
trait WarehouseTable extends TableSource:
  /**
    * The version this table reads, for a write of rows made from it to detect later changes. None
    * for a table at a version that the query names, and for a warehouse that detects none
    */
  def read: Option[TableRead] = None

  /** Where the table is stored, for messages */
  def path: String

  /** The table properties */
  def properties: Map[String, String]

  /** Whether the table has no data files, so no rows, from metadata only */
  def hasNoFiles: Boolean

/** One data file of a warehouse table, read with the table's columns */
trait WarehousePart extends TableSource:
  /** The file, as [[Warehouse.replaceFiles]] takes it */
  def filePath: String

  /** Close what scans of the part that weren't read to their end hold */
  def close(): Unit = ()

/** A change of a warehouse table's columns or properties that [[Warehouse.alter]] applies */
enum TableAlteration:
  /** A nullable column at the end */
  case AddColumn(field: Field)
  case DropColumn(name: String)
  case RenameColumn(from: String, to: String)

  /** A type change that keeps every value: int to long, or an integer or float to double */
  case WidenColumn(name: String, ptype: PType)
  case SetProperty(key: String, value: String)
