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

import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetDatasetOptions
import wvlet.uni.cloud.parquet.ParquetException

import scala.collection.mutable

/**
  * Whether the rows that a write adds to the Iceberg table at `path` have keys that no other writer
  * added since the write read the table. The write has compared its rows with those at `since`, so
  * only the key columns of files added later are read
  *
  * @param batches
  *   the rows, in the columns `schema` of the table
  * @param replaced
  *   the files that the write removes
  * @param inserted
  *   the keys that a keyed write inserts, compared as the table's declared unique keys are
  */
private[catalog] class IcebergNewKeys(
    path: String,
    schema: Schema,
    batches: Seq[Batch],
    replaced: Seq[String],
    since: IcebergState,
    inserted: Option[InsertedKeys]
):
  import IcebergNewKeys.*

  // The snapshot whose rows were compared last
  private var compared = since.currentSnapshot

  private val ours = mutable.HashMap.empty[Seq[String], Set[Seq[Any]]]

  private def keysOf(rows: Iterator[Batch], columns: Seq[Int]): Iterator[Seq[Any]] = rows.flatMap(
    b => Iterator.range(0, b.size).map(r => comparable(columns.map(b.column(_).get(r))))
  )

  /** Whether the write may commit on the snapshot of `now` */
  def areNewIn(now: Option[IcebergRead.Metadata]): Boolean = now.exists { m =>
    val snapshot = m.state.currentSnapshot
    val keys     = declaredKeys(m, schema)
    if !m.state.hasColumnsOf(since) then
      // A replace that adds no keys checks the state of its files itself
      keys.isEmpty && inserted.forall(_.values.isEmpty) && replaced.nonEmpty
    else if snapshot == compared then
      true
    else
      val isNew = snapshot.forall(hasNoneOf(keys, _))
      if isNew then
        compared = snapshot
      isNew
  }

  private def hasNoneOf(keys: Seq[Seq[String]], snapshot: Long): Boolean =
    val declared = keys.map { key =>
      val columns = key.map(k => schema.names.indexWhere(_.equalsIgnoreCase(k)))
      columns.map(schema.names) ->
        // A row with a NULL in a declared key collides with no other row
        ours.getOrElseUpdate(
          key,
          keysOf(batches.iterator, columns).filterNot(_.contains(null)).toSet
        )
    }
    val mine = (declared ++ inserted.map(k => k.columns -> k.values.map(comparable))).filter(
      _._2.nonEmpty
    )
    mine.isEmpty || {
      // All files are compared when that snapshot has expired
      val known = compared.flatMap(filesAt(path, _)).getOrElse(Set.empty) ++ replaced
      withSnapshot(path, snapshot) { ds =>
        ds.files
          .filterNot(f => known.contains(f.path))
          .forall { f =>
            val part = DataFilePart(path, schema, ds, f)
            try mine.forall { (names, values) =>
                val rows = part.scan(ScanSpec(columns = Some(names)))
                !keysOf(rows, names.indices).exists(values.contains)
              }
            finally part.close()
          }
      }.getOrElse(false)
    }

end IcebergNewKeys

private[catalog] object IcebergNewKeys:
  private def comparable(key: Seq[Any]): Seq[Any] = ZSet.keyOf(key.toIndexedSeq)

  /** The unique keys that `create table` declared for a table of the columns `schema` */
  def declaredKeys(m: IcebergRead.Metadata, schema: Schema): Seq[Seq[String]] = m
    .property(TableWriter.SpecProperty)
    .filter(_.nonEmpty)
    .toSeq
    .flatMap(TableWriter.specFromJson(_, schema).uniqueKeys)
    // Another engine may have renamed or dropped a key's column
    .filter(_.forall(k => schema.names.exists(_.equalsIgnoreCase(k))))

  // None when the table hasn't that snapshot anymore
  private def withSnapshot[A](path: String, snapshot: Long)(body: ParquetDataset => A): Option[A] =
    val ds =
      try
        Some(Parquet.dataset(path, ParquetDatasetOptions.default.withSnapshotId(snapshot)))
      catch
        case _: ParquetException =>
          None
    ds.map { d =>
      try body(d)
      finally d.close()
    }

  private def filesAt(path: String, snapshot: Long): Option[Set[String]] =
    withSnapshot(path, snapshot)(_.files.map(_.path).toSet)

end IcebergNewKeys
