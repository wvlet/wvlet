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
package wvlet.lang.engine.catalog.lstore

import wvlet.uni.cloud.plazma.MPC1
import wvlet.uni.cloud.plazma.MPC1WriteOptions
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.msgpack.spi.Value
import wvlet.uni.msgpack.spi.Value.*

/** Writes MPC1 files for tests, in folders outside any database */
object Mpc1TestFiles:
  /** A new empty folder, as an absolute path */
  def folder(): String =
    val dir =
      IOPath
        .currentDir
        .resolve(s"target/mpc1-files/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}")
        .normalize
    FileSystem.createDirectoryIfNotExists(dir)
    dir.posixPath

  private def valueOf(v: Any): Value =
    v match
      case null =>
        NilValue
      case x: Int =>
        LongValue(x)
      case x: Long =>
        LongValue(x)
      case x: Double =>
        DoubleValue(x)
      case x: Boolean =>
        BooleanValue(x)
      case x: String =>
        StringValue(x)
      case x: Value =>
        x
      case other =>
        throw IllegalArgumentException(s"No MessagePack value of ${other}")

  def bytes(columns: Seq[String], rows: Seq[Seq[Any]], gzip: Boolean = true): Array[Byte] =
    val options =
      if gzip then
        MPC1WriteOptions.default
      else
        MPC1WriteOptions.default.noCompression()
    val w = MPC1.newWriter(options)
    rows.foreach(r => w.addRow(columns.zip(r.map(valueOf))*))
    w.toByteArray

  /** Writes a file of `rows` and returns its path */
  def write(path: String, columns: Seq[String], rows: Seq[Seq[Any]]): String =
    FileSystem.writeBytes(path, bytes(columns, rows))
    path

end Mpc1TestFiles
