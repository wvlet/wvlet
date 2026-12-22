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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.vector.*
import wvlet.uni.io.FileSystem

/**
  * How each task of a write turns its rows into data files: Parquet files in the folder `dir`, with
  * the columns of `schema`, each read from the query's column at `sources` and cast to its type
  */
final case class WriteSink(
    dir: String,
    schema: Schema,
    sources: IndexedSeq[Int],
    compression: Option[String] = None
):
  /** Fail unless this process sees the folder, which only the coordinator creates */
  def check(): Unit =
    if !FileSystem.isDirectory(dir) then
      throw WriteFolderMissing(s"The folder of the write isn't visible: ${dir}")

  /** Write `batches`, with the columns of `from`, to files named by `prefix`: none without rows */
  def write(prefix: String, from: Schema, batches: Iterator[Batch]): Seq[WrittenFile] =
    val rows = batches.filter(_.size > 0)
    if !rows.hasNext then
      Nil
    else
      // Writing the file would create a folder that the coordinator already deleted
      check()
      val path       = s"${dir}/${prefix}0.parquet"
      var count      = 0L
      val order      = sources.toArray
      val noDefaults = IndexedSeq.fill[Any](schema.size)(null)
      try
        writeFile(
          path,
          rows.map { b =>
            count += b.size
            TableWriter.castBatch(b, from, schema, order, noDefaults)
          }
        )
        Seq(WrittenFile(path, count, FileSystem.info(path).size))
      catch
        case e: Throwable =>
          try
            FileSystem.deleteIfExists(path)
          catch
            case d: Exception =>
              e.addSuppressed(d)
          throw e

  /** Write one file, also without rows */
  def writeFile(path: String, batches: Iterator[Batch]): Unit = DataFileWriter.write(
    path,
    schema,
    batches,
    Map("format" -> "parquet") ++ compression.map("compression" -> _)
  )

end WriteSink

object WriteSink:
  /** A sink of a query's own columns */
  def of(dir: String, schema: Schema, compression: Option[String]): WriteSink = WriteSink(
    dir,
    schema.mapFields(_.noQualifier),
    schema.fields.indices,
    compression
  )

/** A process doesn't see the folder that a write's files go to */
final class WriteFolderMissing(message: String) extends Exception(message)

/** An operator whose rows several tasks can write, instead of returning them */
trait WritingOperator extends Operator:
  /**
    * Run the query, each task writing its rows to `sink`, until every task's files are committed to
    * `commit`. Throws [[WriteFolderMissing]] when a worker doesn't see the sink's folder
    */
  def writeRows(sink: WriteSink, commit: WriteCommit): Unit
