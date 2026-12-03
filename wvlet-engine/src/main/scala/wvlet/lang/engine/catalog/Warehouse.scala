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

import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.iceberg.IcebergTableChange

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
  def tables: Seq[ManagedTable]

  /** Whether table `key` exists */
  def exists(key: String): Boolean

  /** Table `key`, whether or not it exists */
  def table(key: String): ManagedTable

  /** A new table with no rows, or (with `replace`) one that replaces an existing table */
  def create(
      key: String,
      schema: Schema,
      properties: Map[String, String],
      replace: Boolean
  ): ManagedTable

  /** Replaces every row (creating the table when there is none) */
  def replace(
      key: String,
      schema: Schema,
      batches: Seq[Batch],
      properties: Map[String, String] = Map.empty
  ): ManagedTable

  /** Adds rows already cast to the table schema */
  def append(key: String, schema: Schema, batches: Seq[Batch]): ManagedTable

  /**
    * Replaces only `files` (from [[parts]]) with `batches`, already cast to the table schema, in
    * one commit: a copy-on-write update or delete
    */
  def replaceFiles(
      key: String,
      schema: Schema,
      files: Seq[String],
      batches: Seq[Batch]
  ): ManagedTable

  /**
    * The table's data files as parts that read with the table's schema, and a function that closes
    * them
    */
  def parts(key: String, schema: Schema): (Seq[DataFilePart], () => Unit)

  /** Metadata-only changes: schema changes and table properties */
  def alter(key: String, changes: Seq[IcebergTableChange]): ManagedTable

  /** Moves table `key` to `to`, both keys of this warehouse */
  def rename(key: String, to: String): ManagedTable

  /** Deletes table `key` and its data */
  def drop(key: String): Unit

end Warehouse

object Warehouse:
  /** A warehouse of Apache Iceberg tables in the folder `root` */
  def apply(root: String): Warehouse = IcebergWarehouse(root)
