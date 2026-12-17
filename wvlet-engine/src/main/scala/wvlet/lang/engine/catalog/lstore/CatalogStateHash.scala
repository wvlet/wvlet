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

import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*

/**
  * A hash of what reads see at one version of a catalog: every table with its schema and
  * properties, every live file with its entry and statistics, the snapshots, and every workspace
  * with its properties and entries, and the merges. A table with delete files adds them with their
  * key columns, and the seq each data file's rows date from. It is the same on the JVM, Node.js,
  * and Native for the same log, and the same with or without a root, since a root never changes a
  * read. 64-bit FNV-1a over a canonical MessagePack encoding, as 16 hex digits
  */
object CatalogStateHash:
  def of(view: CatalogView): String =
    val tables = view
      .tables
      .toSeq
      .sortBy((id, _) => (id.seq, id.tx, id.ord))
      .map { (id, t) =>
        val files   = view.files(id)
        val deletes = view.deleteFiles(id)
        ArrayValue(
          Seq(
            CatalogCodec.id(id),
            StringValue(t.name),
            LongValue(t.schemaVersion),
            LongValue(t.nextColumnId),
            t.parent.map(CatalogCodec.id).getOrElse(NullValue),
            t.forkSeq.map(LongValue(_)).getOrElse(NullValue),
            ArrayValue(
              t.properties
                .toSeq
                .sorted
                .map((k, v) => ArrayValue(Seq(StringValue(k), StringValue(v))))
            ),
            ArrayValue(
              view
                .schema(id)
                .map((c, col) =>
                  ArrayValue(Seq(LongValue(c), StringValue(col.name), StringValue(col.dataType)))
                )
            ),
            ArrayValue(files.map((f, p) => file(f, p)))
          ) ++ (
            if deletes.isEmpty then
              t.schema.map(CatalogCodec.id).toSeq
            else
              // With delete files, the seq each data file's rows date from changes the rows
              Seq(
                t.schema.map(CatalogCodec.id).getOrElse(NullValue),
                ArrayValue(
                  deletes.map((f, p) =>
                    ArrayValue(Seq(file(f, p), ArrayValue(p.keys.map(k => LongValue(k)))))
                  )
                ),
                ArrayValue(files.map((f, p) => LongValue(p.sinceOf(f))))
              )
          )
        )
      }
    val snapshots = view
      .snapshots
      .toSeq
      .sortBy(_._1)
      .map((name, s) =>
        ArrayValue(
          Seq(
            StringValue(name),
            s.table.map(CatalogCodec.id).getOrElse(NullValue),
            LongValue(s.seq)
          )
        )
      )
    // Schemas, by id, only when any exists, so a database without them keeps its hash
    val schemas = view
      .schemaRows
      .sortBy(_._1)
      .map((id, name) => ArrayValue(Seq(CatalogCodec.id(id), StringValue(name))))
    // Workspaces with their entries, only when any exists, after the schemas (empty or not)
    val workspaces = view
      .workspaces
      .toSeq
      .sortBy(_._1)
      .map { (id, w) =>
        ArrayValue(
          Seq(
            CatalogCodec.id(id),
            StringValue(w.name),
            w.schema.map(CatalogCodec.id).getOrElse(NullValue),
            CatalogCodec.pairs(w.properties.toSeq),
            ArrayValue(view.entries(id).map((p, e) => CatalogCodec.workspaceEntry(p, e)).toSeq)
          )
        )
      }
    // Merges, by id, only when any exists, after the schemas and workspaces (empty or not)
    val merges = view
      .merges
      .toSeq
      .sortBy(_._1)
      .map((id, m) => ArrayValue(CatalogCodec.id(id) +: CatalogCodec.mergeFields(m)))
    val state =
      Seq(ArrayValue(tables), ArrayValue(snapshots)) ++
        Option.when(schemas.nonEmpty || workspaces.nonEmpty || merges.nonEmpty)(
          ArrayValue(schemas)
        ) ++ Option.when(workspaces.nonEmpty || merges.nonEmpty)(ArrayValue(workspaces)) ++
        Option.when(merges.nonEmpty)(ArrayValue(merges))
    hex(fnv1a(LogBatchCodec.encodeValue(ArrayValue(state))))

  end of

  private def file(f: FileId, p: PartitionRow): LogValue = ArrayValue(
    Seq(
      ArrayValue(Seq(LongValue(f.seq), LongValue(f.tx), LongValue(f.op), LongValue(f.n))),
      StringValue(p.file.path),
      LongValue(p.file.rows),
      LongValue(p.file.bytes),
      p.file.checksum.map(LongValue(_)).getOrElse(NullValue),
      LongValue(p.schemaVersion),
      // Inline rows keep the writer's column order, partition sets sort by column id
      CatalogCodec.stats(p.file.stats.sortBy(_.columnId))
    )
  )

  private def fnv1a(bytes: Array[Byte]): Long =
    var h = 0xcbf29ce484222325L
    var i = 0
    while i < bytes.length do
      h = (h ^ (bytes(i) & 0xff)) * 0x100000001b3L
      i += 1
    h

  private def hex(h: Long): String =
    val s = java.lang.Long.toHexString(h)
    "0" * (16 - s.length) + s

end CatalogStateHash
