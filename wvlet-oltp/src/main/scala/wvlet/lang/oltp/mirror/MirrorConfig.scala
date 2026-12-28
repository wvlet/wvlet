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
package wvlet.lang.oltp.mirror

import wvlet.lang.api.StatusCode
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.table.ColumnType
import wvlet.lang.oltp.table.OltpTable
import wvlet.lang.oltp.table.TableCodec

/**
  * The text index of a mirrored table, which full-text searches of the table use.
  *
  * @param columns
  *   the string columns to index; none removes the table's index ([[MirrorTextIndex.none]])
  * @param tokenizer
  *   how texts are cut into terms
  */
case class MirrorTextIndex(columns: Seq[String], tokenizer: TextAnalyzer = TextAnalyzer.default):
  def withColumns(c: Seq[String]): MirrorTextIndex    = copy(columns = c)
  def withTokenizer(t: TextAnalyzer): MirrorTextIndex = copy(tokenizer = t)

object MirrorTextIndex:
  /** The setting that removes the index a table has */
  val none: MirrorTextIndex = MirrorTextIndex(Nil)

/**
  * A vector index of a mirrored table, which nearest-neighbor searches of the table use.
  *
  * @param column
  *   the column of lists of numbers to index
  * @param metric
  *   the distance that searches rank by; a search by another one doesn't use the index
  */
case class MirrorVectorIndex(column: String, metric: VectorMetric = VectorMetric.Cosine):
  def withColumn(c: String): MirrorVectorIndex       = copy(column = c)
  def withMetric(m: VectorMetric): MirrorVectorIndex = copy(metric = m)

object MirrorVectorIndex:
  /** The setting that removes the index a table has */
  val none: Seq[MirrorVectorIndex] = Nil

/**
  * An OLTP table mirrored into L-Store: the rows under key `prefix`, as L-Store table `name`.
  *
  * @param name
  *   the L-Store table
  * @param prefix
  *   the OLTP key prefix of the table's rows; a row's key is the prefix plus its primary key
  * @param schema
  *   the L-Store table's columns
  * @param keyColumns
  *   the columns that hold the primary key, which cuts match rows by
  * @param decodeKey
  *   the key columns' values of a primary key, in the order of `keyColumns`, none of them null
  * @param decodeRow
  *   the row's values in schema order, from its primary key and its OLTP value
  * @param textIndex
  *   the table's text index. A new or changed one is declared by the next cut that lands, so it
  *   waits while the store has nothing new. None keeps the index the table has, if any;
  *   [[MirrorTextIndex.none]] removes it
  * @param vectorIndexes
  *   all vector indexes of the table. They are declared, kept, and removed
  *   ([[MirrorVectorIndex.none]]) as `textIndex` is
  */
case class MirrorTable(
    name: String,
    prefix: Bytes,
    schema: Schema,
    keyColumns: Seq[String],
    decodeKey: Bytes => IndexedSeq[Any],
    decodeRow: (Bytes, Bytes) => IndexedSeq[Any],
    textIndex: Option[MirrorTextIndex] = None,
    vectorIndexes: Option[Seq[MirrorVectorIndex]] = None
):
  require(keyColumns.nonEmpty, s"Mirrored table ${name} has no key column")

  /** The key columns' indexes in [[schema]], in key order */
  val keyIndexes: IndexedSeq[Int] =
    keyColumns
      .map { c =>
        val i = schema.fields.indexWhere(_.name.equalsIgnoreCase(c))
        require(i >= 0, s"Key column ${c} is not a column of ${name}")
        i
      }
      .toIndexedSeq

  /** The key columns, in key order */
  val keySchema: Schema = Schema(keyIndexes.map(schema(_)))

  textIndex
    .toSeq
    .flatMap(_.columns)
    .foreach(checkIndexColumn("text", "string columns", _)(_ == PType.Str))

  vectorIndexes
    .toSeq
    .flatten
    .foreach(i =>
      checkIndexColumn("vector", "a column of lists of numbers", i.column) {
        case PType.ListT(e) =>
          e.isNumeric
        case _ =>
          false
      }
    )

  private def checkIndexColumn(kind: String, needed: String, column: String)(
      isIndexable: PType => Boolean
  ): Unit =
    val f = schema
      .fields
      .find(_.name.equalsIgnoreCase(column))
      .getOrElse(
        throw StatusCode
          .COLUMN_NOT_FOUND
          .newException(
            s"${kind.capitalize} index column ${column} is not a column of mirrored table ${name}"
          )
      )
    if !isIndexable(f.ptype) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"A ${kind} index needs ${needed}, but ${f.name} of mirrored table ${name} is ${f.ptype}"
        )

  /** Whether OLTP key `key` is a row of this table */
  def holds(key: Bytes): Boolean = key.startsWith(prefix)

  /** The primary key of OLTP key `key`, a row of this table */
  def primaryKey(key: Bytes): Bytes = key.slice(prefix.length, key.length)

  def withName(n: String): MirrorTable                                 = copy(name = n)
  def withPrefix(p: Bytes): MirrorTable                                = copy(prefix = p)
  def withSchema(s: Schema): MirrorTable                               = copy(schema = s)
  def withKeyColumns(c: Seq[String]): MirrorTable                      = copy(keyColumns = c)
  def withDecodeKey(f: Bytes => IndexedSeq[Any]): MirrorTable          = copy(decodeKey = f)
  def withDecodeRow(f: (Bytes, Bytes) => IndexedSeq[Any]): MirrorTable = copy(decodeRow = f)
  def withTextIndex(i: MirrorTextIndex): MirrorTable                   = copy(textIndex = Some(i))
  def noTextIndex(): MirrorTable                                       = copy(textIndex = None)
  def withVectorIndexes(i: Seq[MirrorVectorIndex]): MirrorTable = copy(vectorIndexes = Some(i))
  def noVectorIndexes(): MirrorTable                            = copy(vectorIndexes = None)

end MirrorTable

object MirrorTable:
  /** A mirrored table whose primary key is the one column `keyColumn` */
  def apply(
      name: String,
      prefix: Bytes,
      schema: Schema,
      keyColumn: String,
      decodeKey: Bytes => Any,
      decodeRow: (Bytes, Bytes) => IndexedSeq[Any]
  ): MirrorTable = MirrorTable(
    name,
    prefix,
    schema,
    Seq(keyColumn),
    pk => IndexedSeq(decodeKey(pk)),
    decodeRow
  )

  /** The mirror of an OLTP table, with its name, columns, and primary key */
  def of(t: OltpTable): MirrorTable = MirrorTable(
    t.name,
    t.table.prefix,
    Schema(t.columns.map(c => Field(c.name, ptypeOf(c.tpe))).toIndexedSeq),
    t.primaryKey,
    pk => TableCodec.decodeCompositeKey(t.keyTypes, pk),
    (pk, row) => t.decodeRow(pk, row).toIndexedSeq
  )

  private def ptypeOf(t: ColumnType): PType =
    t match
      case ColumnType.Int8 =>
        PType.Int64
      case ColumnType.Int4 =>
        PType.Int32
      case ColumnType.Float8 =>
        PType.Float64
      case ColumnType.Bool =>
        PType.Bool
      case ColumnType.Text =>
        PType.Str

end MirrorTable

/**
  * Settings of a [[MirrorSubscriber]].
  *
  * @param sourceId
  *   the OLTP source's id (`[A-Za-z0-9_.-]+`), recorded as `oltp:<id>` in each commit's `reads`
  * @param tables
  *   the mirrored tables; their key prefixes must not overlap
  * @param author
  *   the author of the L-Store commits
  * @param maxRetries
  *   how many times a cut is built again after a conflict before it fails
  * @param maxCatchUpVersions
  *   the most versions one cut applies; a mirror further behind catches up in several cuts
  * @param copyOnWrite
  *   whether a cut rewrites the files that hold a changed key, instead of adding a delete file of
  *   the changed keys and a file of their new rows (merge-on-read)
  * @param compactAt
  *   after a cut, a table whose delete files hold more rows than this fraction of its data files'
  *   rows is compacted, which retires its delete files; None never compacts
  * @param backgroundCompaction
  *   whether compactions, and the builds of index segments, run on the subscriber's own thread, so
  *   they never delay the next cut, instead of in line after the cut
  * @param replaceExisting
  *   whether the first cut may replace a table of the same name that no mirror wrote
  */
case class MirrorConfig(
    sourceId: String,
    tables: Seq[MirrorTable],
    author: String = "oltp-mirror",
    maxRetries: Int = 8,
    maxCatchUpVersions: Long = 1000000L,
    copyOnWrite: Boolean = false,
    compactAt: Option[Double] = Some(0.2),
    backgroundCompaction: Boolean = true,
    replaceExisting: Boolean = true
):
  require(maxCatchUpVersions > 0, s"maxCatchUpVersions must be positive: ${maxCatchUpVersions}")
  require(compactAt.forall(_ >= 0), s"compactAt must not be negative: ${compactAt}")

  require(
    sourceId.nonEmpty && sourceId.forall(c => c.isLetterOrDigit && c < 128 || "_.-".contains(c)),
    s"Invalid OLTP source id: ${sourceId}"
  )

  require(
    tables.forall(a => tables.forall(b => (a eq b) || !a.prefix.startsWith(b.prefix))),
    "Mirrored tables' key prefixes overlap"
  )

  def withSourceId(id: String): MirrorConfig                 = copy(sourceId = id)
  def withTables(t: Seq[MirrorTable]): MirrorConfig          = copy(tables = t)
  def withAuthor(a: String): MirrorConfig                    = copy(author = a)
  def withMaxRetries(n: Int): MirrorConfig                   = copy(maxRetries = n)
  def withMaxCatchUpVersions(n: Long): MirrorConfig          = copy(maxCatchUpVersions = n)
  def withCopyOnWrite(enabled: Boolean = true): MirrorConfig = copy(copyOnWrite = enabled)
  def withCompactAt(fraction: Double): MirrorConfig          = copy(compactAt = Some(fraction))
  def noCompactAt(): MirrorConfig                            = copy(compactAt = None)
  def withBackgroundCompaction(enabled: Boolean = true): MirrorConfig = copy(backgroundCompaction =
    enabled
  )

  def withReplaceExisting(enabled: Boolean = true): MirrorConfig = copy(replaceExisting = enabled)

end MirrorConfig
