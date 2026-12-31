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

import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.exec.WireInput
import wvlet.lang.engine.vector.Schema

/**
  * A [[RuntimePlan]] as bytes that another process of the same build decodes into a plan that runs
  * the same: functions are re-made from their [[wvlet.lang.engine.expr.FnRef]]s, sources re-opened
  * from their [[wvlet.lang.engine.catalog.SourceDescriptor]]s, and constants and rows read back
  * with their types. What can't leave its process (an in-memory table, a shared CTE, a lambda bound
  * on first use) is a reference into [[LocalObjects]], which a fragment for another process rejects
  */
object FragmentCodec:
  /** The bytes every fragment starts with */
  val Magic: Int = 0x57564652 // "WVFR"

  /** The codec version; a decoder rejects another one */
  val Version: Int = 26

  /**
    * The bytes of `plan`, with objects that stay in this process put into `locals`, and the Bloom
    * filters `blooms` gives an id for as that id, for the reader to fetch once. A source stays in
    * this process unless `describe` gives its descriptor
    */
  def encode(
      plan: RuntimePlan,
      locals: LocalObjects = LocalObjects.none,
      blooms: KeyBloom => Option[Long] = _ => None,
      describe: TableSource => Option[SourceDescriptor] = _.descriptor
  ): Array[Byte] =
    val w = FragmentWriter(locals, blooms, describe)
    w.header()
    w.plan(plan)
    w.result

  /**
    * The plan of bytes written by [[encode]], with references into `locals`, its file sources from
    * `files`, and the Bloom filters written as ids from `blooms`
    */
  def decode(
      bytes: Array[Byte],
      locals: LocalObjects = LocalObjects.none,
      files: SourceDescriptor.Files => TableSource = SourceDescriptor.openFiles,
      blooms: Long => KeyBloom = noBlooms
  ): RuntimePlan =
    val r = FragmentReader(bytes, locals, files, blooms)
    WireInput.reading("A plan fragment") {
      r.header()
      r.plan()
    }

  /** The bytes of a write task's sink, read by [[decodeSink]] of the same build */
  def encodeSink(sink: WriteSink): Array[Byte] =
    val w = FragmentWriter(LocalObjects.none)
    w.header()
    w.sink(sink)
    w.result

  def decodeSink(bytes: Array[Byte]): WriteSink =
    val r = FragmentReader(bytes, LocalObjects.none)
    WireInput.reading("A plan fragment") {
      r.header()
      r.sink()
    }

  def encodeFiles(files: Seq[WrittenFile]): Array[Byte] =
    val w = FragmentWriter(LocalObjects.none)
    w.header()
    w.writtenFiles(files)
    w.result

  def decodeFiles(bytes: Array[Byte]): Seq[WrittenFile] =
    val r = FragmentReader(bytes, LocalObjects.none)
    WireInput.reading("A plan fragment") {
      r.header()
      r.writtenFiles()
    }

  /** A folder of an object store and how to reach it, without credentials */
  def encodeFolder(d: ObjectDatabase): Array[Byte] =
    val w = FragmentWriter(LocalObjects.none)
    w.header()
    w.database(d)
    w.result

  def decodeFolder(bytes: Array[Byte]): ObjectDatabase =
    val r = FragmentReader(bytes, LocalObjects.none)
    WireInput.reading("A plan fragment") {
      r.header()
      r.database()
    }

  /** For fragments with no Bloom filter written as an id */
  val noBlooms: Long => KeyBloom =
    id => throw IllegalStateException(s"No Bloom filter ${id} to read the fragment with")

end FragmentCodec
