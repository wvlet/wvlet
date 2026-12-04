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
package wvlet.lang.runner.connector

import wvlet.lang.compiler.DBType
import wvlet.lang.connector.DBConnector
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.engine.vector.Vec
import wvlet.lang.engine.vector.VecBuilder
import wvlet.uni.log.LogSupport

import java.nio.file.Files
import java.nio.file.Path
import scala.util.control.NonFatal

/**
  * Reads a part from an in-process DuckDB as a Parquet file instead of text rows: DuckDB writes the
  * part's result with `COPY (<query>) TO '<tmp>.parquet'`, and the engine reads the file with
  * [[ParquetSource]]. A column whose Parquet type isn't the declared one is converted as the text
  * path would parse it (wider integers and decimals); for any other mismatch (e.g. a `timestamp
  * with time zone` declared as text, or a HUGEINT sum written as a double) the part is read as text
  * rows instead
  */
object ParquetPartTransport extends LogSupport:

  /** Whether parts of `db` can be read as Parquet files: DuckDB runs in this process */
  def supports(db: DBConnector): Boolean = db.dbType == DBType.DuckDB

  /**
    * Run `query` on a session of `db`, writing its result to a temporary Parquet file, and return
    * its rows laid out as `schema`. None when a column can't be read as its declared type
    */
  def open(db: DBConnector, query: String, schema: Schema): Option[OpenedFragment] =
    val file = Files.createTempFile("wvlet-part-", ".parquet")
    try
      write(db, query, file)
      val source = ParquetSource("part", file.toString)
      conversions(source.schema.types, schema.types) match
        case None =>
          debug(
            s"Reading a part as text rows: its Parquet types ${source.schema.types} " +
              s"don't convert to ${schema.types}"
          )
          delete(file)
          None
        case Some(convert) =>
          val (batches, close) =
            source.scanSplits(ScanSpec()) match
              case Some(s) =>
                (s.parts.iterator.flatMap(p => p()), s.close)
              case None =>
                (source.scan(ScanSpec()), () => ())
          val handle: AutoCloseable =
            () =>
              try close()
              finally delete(file)
          Some(OpenedFragment(batches.map(convert), handle, () => ()))
    catch
      case e: Throwable =>
        delete(file)
        throw e

  end open

  private def write(db: DBConnector, query: String, file: Path): Unit =
    val conn = db.newSession
    try
      val stmt = conn.createStatement()
      // A cancelled statement stops the copy, which holds the scan until the whole part is written
      val running = Option(QueryToken.current).map(_.onCancel(() => stmt.cancel()))
      try
        stmt.execute(s"copy (${query}) to '${file.toString.replace("'", "''")}' (format parquet)")
      finally
        running.foreach(_.close())
        stmt.close()
    finally
      conn.close()

  /**
    * How to turn a batch of the file's columns (`from`) into one of the declared columns (`to`), or
    * None when a column has no exact conversion. A scan of no columns reads one placeholder column
    * and keeps only the row count
    */
  private[connector] def conversions(
      from: IndexedSeq[PType],
      to: IndexedSeq[PType]
  ): Option[Batch => Batch] =
    if to.isEmpty then
      Some(b => Batch.ofRows(b.size))
    else if from.size != to.size || !from.zip(to).forall(convertible) then
      None
    else if from == to then
      Some(identity)
    else
      Some { b =>
        Batch(
          Array.tabulate(to.size) { i =>
            if from(i) == to(i) then
              b.column(i)
            else
              cast(b.column(i), from(i), to(i), b.size)
          },
          b.size
        )
      }

  // Conversions that give the values the text path parses from the connector's text
  private def convertible(from: PType, to: PType): Boolean =
    (from, to) match
      case (f, t) if f == t =>
        true
      case (PType.Int32, PType.Int64) =>
        true
      case (PType.Int32 | PType.Int64 | _: PType.Decimal, _: PType.Decimal) =>
        true
      case _ =>
        false

  private def cast(v: Vec, from: PType, to: PType, size: Int): Vec =
    val b = VecBuilder(to, size)
    var i = 0
    while i < size do
      if v.isNull(i) then
        b.addNull()
      else
        b.add(ValueOps.cast(v.get(i), from, to))
      i += 1
    b.result()

  private def delete(file: Path): Unit =
    try
      Files.deleteIfExists(file)
    catch
      case NonFatal(e) =>
        warn(s"Failed to delete a part file ${file}: ${e.getMessage}")

end ParquetPartTransport
