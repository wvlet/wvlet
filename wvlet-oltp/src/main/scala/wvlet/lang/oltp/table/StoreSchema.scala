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
package wvlet.lang.oltp.table

import wvlet.lang.api.StatusCode
import wvlet.lang.lstore.JsonRecord
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.DurableFile
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpStore
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.NoSuchFileException
import wvlet.uni.json.JSON.*
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * The record of the columns that a store's rows were written with. A row holds its values by
  * position, so with other columns it may read as wrong values without an error.
  */
private[oltp] class StoreSchema(record: StoreSchema.Record) extends LogSupport:
  import StoreSchema.*

  /**
    * Records the columns of `tables`, after a check that the rows of `store` can be read with them.
    * It must be the only user of the store meanwhile, and come before any write. A table that is no
    * longer declared stays recorded, since its rows stay
    *
    * @throws TableError
    *   when a table has rows and other columns than they can be read with
    */
  def align(store: OltpStore, tables: Seq[OltpTable]): Unit =
    val recorded = read().map(c => c.table.toLowerCase -> c).toMap
    val declared = tables.flatMap { t =>
      val now    = Columns.of(t)
      val old    = recorded.get(t.name.toLowerCase)
      val sample =
        if old.contains(now) then
          Nil
        else
          rowsOf(store, t, 100)
      old match
        case Some(o) if sample.nonEmpty =>
          now
            .whyUnreadable(o)
            .foreach { why =>
              throw TableError(
                SqlState.FeatureNotSupported,
                s"The rows of table ${t.name} can't be read with its new columns: ${why}. Take " +
                  "this change back, or add a table with the new columns under another name and " +
                  "copy the rows"
              )
            }
          Some(now)
        // Written before stores had this file, so the definitions are all there is to go by
        case None if sample.nonEmpty && !sample.forall(fits(t, _, _)) =>
          warn(
            s"The rows of table ${t.name} don't match its columns, which may have changed since " +
              "the rows were written"
          )
          None
        case _ =>
          Some(now)
    }
    val updated = recorded ++ declared.map(c => c.table.toLowerCase -> c)
    if updated != recorded then
      write(updated.toSeq.sortBy(_._1).map(_._2))

  end align

  private def rowsOf(store: OltpStore, t: OltpTable, limit: Int) =
    val tx = store.begin(Isolation.SI)
    try tx.scanPrefix(t.table.prefix, limit)
    finally tx.rollback()

  /**
    * Whether the stored row has a value for each column of `t`, and after them only whole values,
    * of last columns that were dropped
    */
  private def fits(t: OltpTable, key: Bytes, row: Bytes): Boolean =
    try
      val pk     = key.slice(t.table.prefix.length, key.length)
      val values = t.decodeRow(pk, row)
      val known  = t.encodeRow(values)
      t.keyOfRow(values) == pk && row.slice(0, known.length) == known &&
      TableCodec.isValues(row, known.length)
    catch
      case NonFatal(_) =>
        false

  private def read(): Seq[Columns] =
    record
      .read()
      .fold(Nil) { b =>
        val json = JsonRecord.parse(record.name, b)
        field(json, "format") match
          case Some(JSONLong(Format)) =>
            array(json, "tables").map(tableOf)
          case Some(JSONLong(v)) =>
            throw StatusCode
              .UNSUPPORTED_LOG_FORMAT
              .newException(
                s"The ${record.name} has format ${v}, which a newer Wvlet wrote: upgrade Wvlet"
              )
          case _ =>
            throw invalid("it lacks a format")
      }

  private def write(tables: Seq[Columns]): Unit = record.write(
    JSONObject(
      Seq("format" -> JSONLong(Format), "tables" -> JSONArray(tables.map(_.toJson).toIndexedSeq))
    ).toJSON
  )

  private def tableOf(v: JSONValue): Columns = Columns(
    string(v, "name"),
    array(v, "key").map(columnOf),
    array(v, "values").map(columnOf)
  )

  private def columnOf(v: JSONValue): OltpColumn =
    val tpe = string(v, "type")
    OltpColumn(
      string(v, "name"),
      ColumnType.of(tpe).getOrElse(throw invalid(s"unknown type ${tpe}"))
    )

  private def field(v: JSONValue, name: String): Option[JSONValue] =
    v match
      case o: JSONObject =>
        o.get(name)
      case _ =>
        None

  private def string(v: JSONValue, name: String): String =
    field(v, name) match
      case Some(JSONString(s)) =>
        s
      case _ =>
        throw invalid(s"it lacks a ${name}")

  private def array(v: JSONValue, name: String): Seq[JSONValue] =
    field(v, name) match
      case Some(JSONArray(vs)) =>
        vs
      case _ =>
        throw invalid(s"it lacks ${name}")

  private def invalid(why: String) = StatusCode
    .UNSUPPORTED_LOG_FORMAT
    .newException(s"Invalid ${record.name}: ${why}")

end StoreSchema

private[oltp] object StoreSchema:
  /** Where a store keeps the columns */
  trait Record:
    /** What messages call it */
    def name: String
    def read(): Option[Array[Byte]]

    /** Replaces the record. It is durable once this returns */
    def write(json: String): Unit

  /** The file `schema` in the folder of a store */
  def inFolder(folder: IOPath): StoreSchema = StoreSchema(
    new Record:
      private val file          = folder.resolve("schema")
      override def name: String = s"schema file ${file}"

      // Not by `exists`, which is also false when the disk fails: any columns would be accepted
      override def read(): Option[Array[Byte]] =
        try
          Some(FileSystem.readBytes(file))
        catch
          case _: NoSuchFileException =>
            None

      override def write(json: String): Unit = DurableFile.replace(file, json)
  )

  // The keys of tables and indexes start with 0x01 and 0x02
  private[table] val storeKey: Bytes = Bytes.wrap(Array[Byte](0)) ++ Bytes("wvlet.schema")

  /**
    * A row of the store itself, for a store that several servers open in turn: the log brings it to
    * each of them, and takes it only from the one that writes
    */
  def inStore(store: OltpStore): StoreSchema = StoreSchema(
    new Record:
      override def name: String                = "schema record of the store"
      override def read(): Option[Array[Byte]] =
        val tx = store.begin(Isolation.SI)
        try tx.get(storeKey).map(_.toArray)
        finally tx.rollback()

      override def write(json: String): Unit =
        val tx = store.begin(Isolation.SI)
        tx.put(storeKey, Bytes(json))
        tx.commit()
  )

  private val Format = 1L

  /**
    * The columns of a table as its rows hold them: the primary key, in key order, and the others,
    * in column order
    */
  case class Columns(table: String, key: Seq[OltpColumn], values: Seq[OltpColumn]):

    /**
      * Why rows that were written with the columns `old` can't be read with these, or None. They
      * can when columns were renamed, the last ones dropped, or `integer` ones widened to `bigint`,
      * whose encodings are the same. A column that takes another's old name counts as moved
      */
    def whyUnreadable(old: Columns): Option[String] =
      val oldNames = (old.key ++ old.values).map(_.name.toLowerCase).toSet

      def changed(now: OltpColumn, was: OltpColumn): Option[String] =
        val name = s"${table}.${now.name}"
        if !now.name.equalsIgnoreCase(was.name) && oldNames(now.name.toLowerCase) then
          Some(s"${name} is where the rows have ${was.name}")
        else if now.tpe != was.tpe && !(was.tpe == ColumnType.Int4 && now.tpe == ColumnType.Int8)
        then
          Some(s"${name} is ${now.tpe.sqlName}, but the rows have ${was.tpe.sqlName}")
        else
          None

      def names(cs: Seq[OltpColumn]) = cs.map(_.name).mkString("(", ", ", ")")
      if key.size != old.key.size then
        Some(s"the primary key is ${names(key)}, but the rows have ${names(old.key)}")
      else
        (key.zip(old.key) ++ values.zip(old.values))
          .iterator
          .flatMap(changed(_, _))
          .nextOption()
          .orElse(
            values
              .drop(old.values.size)
              .headOption
              .map { c =>
                if oldNames(c.name.toLowerCase) then
                  s"${table}.${c.name} is not where the rows have it"
                else
                  s"the rows have no ${table}.${c.name}"
              }
          )

    end whyUnreadable

    private[StoreSchema] def toJson: JSONValue =
      def of(cs: Seq[OltpColumn]) = JSONArray(
        cs.map(c =>
            JSONObject(Seq("name" -> JSONString(c.name), "type" -> JSONString(c.tpe.sqlName)))
          )
          .toIndexedSeq
      )
      JSONObject(Seq("name" -> JSONString(table), "key" -> of(key), "values" -> of(values)))

  end Columns

  object Columns:
    def of(t: OltpTable): Columns = Columns(
      t.name,
      t.keyIndexes.map(t.columns(_)),
      t.columns.indices.filterNot(t.isKeyColumn).map(t.columns(_))
    )

end StoreSchema
