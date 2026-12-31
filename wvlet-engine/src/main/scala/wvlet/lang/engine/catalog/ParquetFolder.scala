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

import wvlet.lang.engine.exec.OperatorStats
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.RemoteCall
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.expr.Kernels
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetFile
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetType
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/**
  * A folder's files as uni's dataset lists them: each file's (path, size), and for a folder of Hive
  * partitions (`key=value/` folders) the partition keys and each file's values (Long, Int,
  * LocalDate or String, as typed by [[ParquetSource.openDataset]]; null for the default partition)
  */
private[catalog] case class FolderListing(
    files: IndexedSeq[(String, Long)],
    keys: IndexedSeq[String] = IndexedSeq.empty,
    values: IndexedSeq[IndexedSeq[Any]] = IndexedSeq.empty
):
  def isPartitioned: Boolean = keys.nonEmpty

/**
  * The files of a folder (or glob) of Parquet files, each read as a single-file [[ParquetSource]]
  * for planning (`folder_file_scans`). A scan of plain files splits into the row groups of every
  * file and reads with a row filter. A scan of Hive partitions splits into its data files, each
  * read through uni's dataset reader, which adds the partition values as columns and skips the
  * files whose values the filters exclude. Planning gets the files' statistics summed or merged,
  * and a partition key's from its values. Only for folders whose files have the folder's columns
  * (but the partition keys) with the same types, and no Iceberg or Delta metadata ([[DatasetFiles]]
  * reads Iceberg tables). With `dataset_file_scans`, files may lack some of the columns (schema
  * evolution, as uni's dataset reader matches columns by name): a scan splits into their row groups
  * as a partitioned one does, reading the missing columns as NULLs, without a row filter
  *
  * @param files
  *   the files' sources, in the dataset's file order (by path)
  * @param listing
  *   the folder's files, to tell whether it changed, and their partition values
  * @param dataset
  *   uni's dataset of this listing, which picks the files of a partitioned scan by their partition
  *   values (no file is opened for that)
  * @param schema
  *   the folder's columns: the files' columns, then the partition keys
  * @param missing
  *   each file's folder columns that the file lacks (none in a folder without schema evolution)
  * @param evolved
  *   whether a file lacks columns or holds them in another order, so that batches are put together
  *   by column name
  * @param table
  *   whether the files are an Iceberg table's that read as plain files (`iceberg_row_groups`),
  *   listed again on every recheck since its deletes may change while its files don't
  * @param columnMaps
  *   per file, the folder columns it holds under another name or type: each one's name in the file
  *   and its type there, cast to the folder's type on read (a catalog that tracks columns by id,
  *   [[ParquetFolder.mapped]]); empty when every file holds its columns by the folder's names
  * @param pinned
  *   whether the files are read at the versions of a [[LocalSnapshot]]
  */
private[catalog] final class ParquetFolder(
    val files: IndexedSeq[ParquetSource],
    val listing: FolderListing,
    dataset: ParquetDataset,
    schema: Schema,
    missing: IndexedSeq[Set[String]],
    evolved: Boolean,
    table: Boolean = false,
    columnMaps: IndexedSeq[Map[String, (String, PType)]] = IndexedSeq.empty,
    pinned: Boolean = false
) extends FolderFiles:
  // An Iceberg table's deletes may change while its files don't
  override def reusable: Boolean = !table

  private val mapped = columnMaps.nonEmpty

  private def typeOf(column: String): PType = schema
    .fields
    .find(_.name == column)
    .map(_.ptype)
    .getOrElse(PType.AnyT)

  // File i's name for folder column `column`
  private def physical(i: Int, column: String): String =
    if mapped then
      columnMaps(i).get(column).map(_._1).getOrElse(column)
    else
      column

  // File i's type of `column` when it differs from the folder's, so its values are cast on read
  private def castFrom(i: Int, column: String): Option[PType] =
    if mapped then
      columnMaps(i)
        .get(column)
        .map(_._2)
        .filter(t => t != typeOf(column) && !typeOf(column).isNested)
    else
      None

  // Column `column` of file i's batch read as its own type, in the folder's type
  private def castColumn(i: Int, column: String, v: Vec): Vec =
    if castFrom(i, column).isDefined then
      Kernels.castTo(v, typeOf(column))
    else
      v

  // The files holding column `column` with the folder's type, by index
  private def holdingAt(column: String): IndexedSeq[Int] = files
    .indices
    .filterNot(i => missing(i)(column) || castFrom(i, column).isDefined)

  // Statistic `stat` of `column` from each file holding it, by the file's name for it; None when
  // some file holds it with another type, whose statistics are in that type
  private def fromHolding[A](
      column: String
  )(stat: (ParquetSource, String) => A): Option[IndexedSeq[A]] =
    Option.when(files.indices.forall(i => castFrom(i, column).isEmpty)) {
      val at = holdingAt(column)
      eachFooter(at.size)(k => stat(files(at(k)), physical(at(k), column)))
    }

  /**
    * Whether the tasks of a distributed query share this listing
    * (`distributed_shared_scan_splits`): a scan's row groups are then selected once per
    * [[ScanSpec]], and per-file statistics and selections read the files' footers in parallel
    */
  @volatile
  private[catalog] var sharedPlanning: Boolean = false

  /** Whether statistics read the files' footers in parallel (`parallel_folder_footers`) */
  @volatile
  private[catalog] var parallelFooters: Boolean = false

  // f(0), ..., f(n - 1) over files: in parallel when the folder's planning is shared
  private def eachFile[A](n: Int)(f: Int => A): IndexedSeq[A] =
    if sharedPlanning then
      TaskRunner.inParallel(TaskRunner.default, n)(f)
    else
      IndexedSeq.tabulate(n)(f)

  // f(0), ..., f(n - 1) over files' footers: also in parallel with `parallel_folder_footers`
  private def eachFooter[A](n: Int)(f: Int => A): IndexedSeq[A] =
    if sharedPlanning || parallelFooters then
      TaskRunner.inParallel(TaskRunner.default, n)(f)
    else
      IndexedSeq.tabulate(n)(f)

  // The row groups each file reads for a scan, by ScanSpec without its per-task decode runner
  private val selections = java
    .util
    .concurrent
    .ConcurrentHashMap[(ScanSpec, Option[Set[Int]]), IndexedSeq[IndexedSeq[(Int, Long, Long)]]]()

  // With `only`, those of the files at these positions, and none of the others
  private def selectedRowGroups(
      spec: ScanSpec,
      only: Option[Set[Int]] = None
  ): IndexedSeq[IndexedSeq[(Int, Long, Long)]] =
    def groupsOf(i: Int): IndexedSeq[(Int, Long, Long)] =
      if only.forall(_.contains(i)) then
        files(i).selectedRowGroups(spec)
      else
        IndexedSeq.empty
    def select(): IndexedSeq[IndexedSeq[(Int, Long, Long)]] =
      if only.isEmpty then
        eachFile(files.size)(groupsOf)
      else
        eachFooter(files.size)(groupsOf)
    val shared = (spec.copy(decodeRunner = None), only)
    // A probe scan's spec holds its task's runtime key sets, equal only to themselves: at most
    // MaxSelections specs are kept, so that those don't pile up for the rest of the query
    if sharedPlanning && selections.size < ParquetFolder.MaxSelections then
      selections.computeIfAbsent(shared, _ => select())
    else if sharedPlanning then
      Option(selections.get(shared)).getOrElse(select())
    else
      select()

  private def all[A](xs: IndexedSeq[Option[A]]): Option[IndexedSeq[A]] = DatasetFiles.all(xs)

  def close(): Unit = dataset.close()

  /** A schema-evolved folder's scans don't take a row filter yet */
  def rowFilters: Boolean = !listing.isPartitioned && !evolved

  /**
    * Whether the scans of a partitioned folder (not schema-evolved) may take a row filter, its
    * partition-key conjuncts decided by each file's values (`partition_row_filters`)
    */
  def partitionRowFilters: Boolean = listing.isPartitioned && !evolved

  /**
    * A plain folder's files, each read as a single file; a partitioned folder's files when `spec`
    * has a row filter, read one row group after another as [[scanSplits]] splits them
    */
  override def scanFiles(spec: ScanSpec): Option[Iterator[Batch]] =
    if mapped || pinned && (listing.isPartitioned || evolved) then
      // Read file by file as a schema-evolved folder's splits: uni's dataset reader matches a
      // mapped folder's columns by name, and reads a pinned folder's files without its fast reads
      Some(
        partitionSplits(spec) match
          case Some(s) =>
            ParquetSource.closing(s.parts.iterator.flatMap(_()), s.close)
          case None =>
            Iterator.empty
      )
    else if !listing.isPartitioned && !evolved then
      Some(ParquetSource.concatenated(files.iterator.map(_.scan(spec))))
    else if partitionRowFilters && spec.rowFilter.isDefined then
      Some(
        partitionSplits(spec) match
          case Some(s) =>
            ParquetSource.closing(s.parts.iterator.flatMap(_()), s.close)
          case None =>
            Iterator.empty
      )
    else
      None

  /** Not for a partition key, which the files don't hold, or a column a file lacks */
  override def noNulls(column: String): Boolean =
    files.nonEmpty && !listing.keys.contains(column) && !missing.exists(_(column)) &&
      files.indices.forall(i => files(i).noNulls(physical(i, column)))

  /**
    * Not for a partition key, which the files don't hold, nor a column that a file holds with
    * another type
    */
  override def exactRange(column: String): Option[(Long, Long)] =
    if listing.keys.contains(column) then
      None
    else
      fromHolding(column)(_.exactRange(_))
        .flatMap(all)
        .filter(_.nonEmpty)
        .map(rs => (rs.map(_._1).min, rs.map(_._2).max))

  /** The sum of the files' row counts */
  lazy val estimatedRows: Option[Long] = all(eachFooter(files.size)(files(_).estimatedRows)).map(
    _.sum
  )

  /**
    * The union of the files' ranges; None when a file has no range for the column. Computed once
    * per listing: join ordering asks for it thousands of times
    */
  def columnRange(column: String): Option[(Long, Long)] =
    cached(column, "range") {
      ParquetFolder.partitionLongs(listing, column) match
        case Some(vs) =>
          val known = vs.flatten
          Option.when(known.nonEmpty)((known.min, known.max))
        case None =>
          fromHolding(column)(_.columnRange(_))
            .flatMap(all)
            .filter(_.nonEmpty)
            .map(rs => (rs.map(_._1).min, rs.map(_._2).max))
    }

  override def realRange(column: String): Option[(Double, Double)] =
    if listing.keys.contains(column) then
      None
    else
      cached(column, "real range") {
        fromHolding(column)(_.realRange(_))
          .flatMap(all)
          .filter(_.nonEmpty)
          .map(rs => (rs.map(_._1).min, rs.map(_._2).max))
      }

  /**
    * The row groups of every file, in file order; for a partition key, one part per file of a
    * non-null partition, holding its value. Computed once per listing
    */
  def partRanges(column: String): Option[IndexedSeq[ColumnPartRange]] =
    cached(column, "parts") {
      ParquetFolder.partitionLongs(listing, column) match
        case Some(vs) =>
          all(files.map(_.estimatedRows)).map(rows =>
            vs.indices.flatMap(i => vs(i).map(v => ColumnPartRange(v, v, rows(i))))
          )
        case None =>
          fromHolding(column)(_.partRanges(_)).flatMap(all).map(_.flatten)
    }

  /**
    * Whether every file holds the column (not a partition key) and is sorted on it
    * ([[ParquetSource.sortedOn]]), with the files' row groups in order. Computed once per listing
    */
  override def sortedOn(column: String): Boolean =
    cached(column, "sorted") {
      Option.when(
        ParquetFolder.partitionLongs(listing, column).isEmpty &&
          holdingAt(column).size == files.size &&
          fromHolding(column)(_.sortedOn(_)).exists(_.forall(identity)) &&
          partRanges(column).exists(ColumnPartRange.ascending)
      )(true)
    }.isDefined

  /**
    * Column `column` of up to `samples` row groups spread over every file's row groups, until
    * [[ParquetSource.ValueSampleRows]] rows, as a single file samples its row groups
    * ([[ParquetSource.sampleColumn]]): data is often written in key order
    */
  def sampleColumn(column: String, samples: Int): Iterator[Batch] =
    // The files don't hold the partition keys
    require(!listing.keys.contains(column), s"${column} is a partition key")
    // Only the files holding the column
    val counts = files
      .indices
      .map(i =>
        if missing(i)(column) then
          0L
        else
          files(i).rowGroupCount.toLong
      )
    val starts = counts.scanLeft(0L)(_ + _)
    val total  = starts.last
    val k      = math.min(total, samples.toLong).toInt
    // The picked row groups as (file, row group in the file), in file order
    val picked = (0 until k)
      .map(i => i.toLong * total / k)
      .distinct
      .map { g =>
        val file = starts.lastIndexWhere(_ <= g, files.size - 1)
        (file, (g - starts(file)).toInt)
      }
    val groupsOf = picked.groupMap(_._1)(_._2).toIndexedSeq.sortBy(_._1)
    val before   =
      groupsOf.scanLeft(0L) { case (rows, (file, groups)) =>
        rows + groups.map(files(file).rowGroupRows).sum
      }
    val read = groupsOf
      .zip(before)
      .takeWhile((_, rows) => rows < ParquetSource.ValueSampleRows)
      .map(_._1)
    def sample(file: Int, groups: Seq[Int]): IndexedSeq[Batch] =
      files(file)
        .sampleRowGroups(physical(file, column), groups)
        .map(b => Batch(Array(castColumn(file, column, b.column(0))), b.size))
        .toIndexedSeq
    if isRemote && ParquetSource.parallelSamples then
      // Each file waits for its requests
      RemoteCall.inParallel(read, RemoteTable.FooterParallelism)(sample(_, _)).iterator.flatten
    else
      read.iterator.flatMap(sample(_, _))

  end sampleColumn

  // The files of one listing are all remote or all local
  private def isRemote: Boolean = files.headOption.exists(_.isRemote)

  /**
    * One part per row group of every file that `spec` doesn't skip. Each file opens when its first
    * part runs and closes after its last, so that a folder of many files doesn't hold them all open
    */
  def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    if listing.isPartitioned || evolved then
      partitionSplits(spec, minParts = 2)
    else
      fileSplits(spec)

  /**
    * The parts of [[scanSplits]] of the files that `keep` accepts by their positions in `paths`,
    * with that position as each part's bucket. `record` gets what counts the row groups as read,
    * for a caller that may not use the parts. None when `paths` aren't this folder's files
    */
  def splitsOfFiles(
      spec: ScanSpec,
      paths: IndexedSeq[String],
      keep: Int => Boolean,
      record: (() => Unit) => Unit
  ): Option[ScanSplits] =
    // uni lists local files by absolute path
    val at       = paths.map(SourceDescriptor.absolute).zipWithIndex.toMap
    val position = listing.files.map((p, _) => at.getOrElse(SourceDescriptor.absolute(p), -1))
    Option.when(!position.contains(-1)) {
      val kept = files.indices.filter(i => keep(position(i))).toSet
      (
        if listing.isPartitioned || evolved then
          partitionSplits(spec, Some(position), keep = kept, record = record)
        else
          fileSplits(spec, Some(position), Some(kept), record)
      ).getOrElse(ScanSplits(IndexedSeq.empty, () => ()))
    }

  override def bucketCount(column: String): Option[Int] = dataset.bucketCounts.get(column)

  override def bucketSplits(spec: ScanSpec, column: String): Option[ScanSplits] = dataset
    .bucketCounts
    .get(column)
    .map { _ =>
      val byPath   = dataset.files.map(f => f.path -> f.buckets.getOrElse(column, -1)).toMap
      val bucketOf =
        (i: Int) =>
          byPath.getOrElse(
            listing.files(i)._1,
            throw StatusCode
              .UNEXPECTED_STATE
              .newException(s"${listing.files(i)._1} is not a file of its table's listing")
          )
      (
        if listing.isPartitioned || evolved then
          partitionSplits(spec, Some(bucketOf))
        else
          fileSplits(spec, Some(bucketOf))
      ).getOrElse(ScanSplits(IndexedSeq.empty, () => ()))
    }

  /**
    * One part per row group of every data file of a partitioned (or schema-evolved) folder that the
    * filters' partition values (and the files' statistics) don't skip. Each file is read as a
    * single file of the columns it holds, without the filters' conjuncts on partition keys or on
    * columns it lacks; its partition values are added as constant columns, and the columns it lacks
    * as NULLs. The row filter's conjuncts on partition keys are decided by each file's values
    * ([[ParquetFolder.decideKeys]]): a file they reject is skipped, and the file reads the rest.
    * None when fewer than `minParts` row groups are left
    */
  private def partitionSplits(
      spec: ScanSpec,
      bucketOf: Option[Int => Int] = None,
      minParts: Int = 1,
      keep: Int => Boolean = _ => true,
      record: (() => Unit) => Unit = _()
  ): Option[ScanSplits] =
    val keys = listing.keys
    val cols = spec.columns.getOrElse(schema.names)
    // Partition keys are text
    val options = ParquetSource.readOptions(schema, spec, binaryAsString = true)._3
    val chosen  =
      if listing.isPartitioned then
        dataset.selectFiles(options).map(_.path).toSet
      else
        listing.files.map(_._1).toSet
    val keySet = keys.toSet
    // Each file's columns read, and its spec with the rest of the row filter `rf`. A row filter's
    // columns may be outside the scan's: a file reading no output column then reads the columns its
    // row filter tests, which the output leaves out
    def fileSpec(i: Int, rf: Option[ParquetFilter]): ScanSpec =
      val skipped = keySet ++ missing(i)
      val read    = cols.filterNot(skipped)
      val s       = spec.copy(
        columns = Some(
          if read.nonEmpty then
            read
          else
            rf.toSeq.flatMap(_.columnNames).distinct
        ),
        filter = spec.filter.flatMap(ParquetFolder.withoutColumns(_, skipped)),
        rowFilter = rf
      )
      if mapped then
        inFile(i, s)
      else
        s
    // Files whose partition values reject the row filter are left out
    def decided(i: Int): Option[Option[ParquetFilter]] =
      spec.rowFilter match
        case None =>
          Some(None)
        case Some(f) =>
          require(!evolved, "A schema-evolved folder takes no row filter")
          ParquetFolder.decideKeys(f, partitionValue(i, _))
    val selected = files
      .indices
      .filter(i => keep(i) && chosen(listing.files(i)._1))
      .flatMap(i => decided(i).map(i -> _))
      .map { (i, rf) =>
        val fs = fileSpec(i, rf)
        (i, fs, files(i).selectedRowGroups(fs))
      }
      .filter(_._3.nonEmpty)
    if selected.iterator.map(_._3.size).sum < minParts then
      None
    else
      val types = cols.map(c => schema.fields.find(_.name == c).map(_.ptype).getOrElse(PType.AnyT))
      val keyOf = cols.map(keys.indexOf)
      // The output columns of file i's batch b (of its columns `read`): its columns, its partition
      // values, and NULLs for the columns it lacks
      def withKeys(i: Int, read: Seq[String], b: Batch, rows: Int): Batch = Batch(
        cols
          .indices
          .map { c =>
            if keyOf(c) >= 0 then
              Vec.constant(types(c), ParquetFolder.engineValue(listing.values(i)(keyOf(c))), rows)
            else
              // A column the file lacks may share its name with another one the file holds
              (
                if missing(i)(cols(c)) then
                  -1
                else
                  read.indexOf(physical(i, cols(c)))
              ) match
                case -1 =>
                  Vec.constant(types(c), null, rows)
                case k =>
                  castColumn(i, cols(c), b.column(k))
          }
          .toArray,
        rows
      )
      val parts   = IndexedSeq.newBuilder[() => Iterator[Batch]]
      val bytes   = IndexedSeq.newBuilder[Long]
      val held    = IndexedSeq.newBuilder[ParquetFolder.FileHolder]
      val buckets = IndexedSeq.newBuilder[Int]
      selected.foreach { (i, fs, groups) =>
        bucketOf.foreach(b => buckets ++= groups.map(_ => b(i)))
        val read = fs.columns.get
        if read.isEmpty then
          // Only partition keys and missing columns: each row group's row count is all there is
          groups.foreach { g =>
            parts += (() => Iterator.single(withKeys(i, read, null, g._2.toInt)))
            bytes += 0L
          }
        else
          val h = ParquetFolder.FileHolder(files(i), fs, groups)
          held += h
          bytes ++= h.groups.map(_._3)
          h.groups
            .foreach(g =>
              parts += (
                () =>
                  val b = h.read(g._1)
                  Iterator.single(withKeys(i, read, b, b.size))
              )
            )
      }
      val holders = held.result()
      if OperatorStats.isCounting then
        record { () =>
          selected.foreach((i, fs, groups) => files(i).recordRead(fs, groups))
          val read = selected.map(_._1).toSet
          files
            .indices
            .filter(i => keep(i) && !read(i))
            .foreach(i => OperatorStats.recordRowGroups(0, files(i).rowGroupCount, 0))
        }
      Some(
        ScanSplits(
          parts.result(),
          () => holders.foreach(_.close()),
          selected.flatMap(_._3.map(_._2)),
          bytes.result(),
          buckets = buckets.result(),
          remote = isRemote,
          groups = selected.flatMap(_._3.map(_._1))
        )
      )
    end if

  end partitionSplits

  /**
    * A scan spec of the folder's columns as file i reads it: its names for the columns, and without
    * the filters' conjuncts on columns it holds with another type (whose statistics are in that
    * type). A mapped folder is schema-evolved, so `spec` has no row filter
    */
  private def inFile(i: Int, spec: ScanSpec): ScanSpec =
    val cast                          = schema.names.filter(castFrom(i, _).isDefined).toSet
    def held(column: String): Boolean = !cast(column) && !missing(i)(column)
    spec.copy(
      columns = spec.columns.map(_.map(physical(i, _))),
      filter = spec
        .filter
        .flatMap(ParquetFolder.withoutColumns(_, cast))
        .map(ParquetFolder.renamed(_, physical(i, _))),
      keyFilters = spec
        .keyFilters
        .filter(k => held(k.column))
        .map(k => k.copy(column = physical(i, k.column))),
      stringKeyFilters = spec
        .stringKeyFilters
        .filter(k => held(k.column))
        .map(k => k.copy(column = physical(i, k.column)))
    )

  /** File i's value of `column` when it is a partition key (null for the default partition) */
  private def partitionValue(i: Int, column: String): Option[Any] =
    val k = listing.keys.indexOf(column)
    Option.when(k >= 0)(listing.values(i)(k))

  /** One part per row group of every file of a plain folder that `spec` doesn't skip */
  private def fileSplits(
      spec: ScanSpec,
      bucketOf: Option[Int => Int] = None,
      only: Option[Set[Int]] = None,
      record: (() => Unit) => Unit = _()
  ): Option[ScanSplits] =
    val groups   = selectedRowGroups(spec, only)
    val selected = files.indices.map(i => i -> groups(i))
    val total    = selected.map(_._2.size).sum
    if total <= 1 && bucketOf.isEmpty then
      None
    else
      record(() =>
        selected.foreach((i, groups) =>
          if only.forall(_.contains(i)) then
            files(i).recordRead(spec, groups)
        )
      )
      val kept    = selected.filter(_._2.nonEmpty)
      val holders = kept.map((i, groups) => ParquetFolder.FileHolder(files(i), spec, groups))
      Some(
        ScanSplits(
          holders.flatMap(h => h.groups.map(g => () => Iterator.single(h.read(g._1)))),
          () => holders.foreach(_.close()),
          holders.flatMap(_.groups.map(_._2)),
          holders.flatMap(_.groups.map(_._3)),
          column =>
            holders
              .map(h => h.source.groupRanges(column).map(rs => h.groups.map(g => rs(g._1))))
              .foldLeft(Option(IndexedSeq.empty[Option[ColumnPartRange]]))((a, b) =>
                a.zip(b).map(_ ++ _)
              ),
          bucketOf.fold(IndexedSeq.empty)(b => kept.flatMap((i, groups) => groups.map(_ => b(i)))),
          remote = isRemote,
          groups = holders.flatMap(_.groups.map(_._1))
        )
      )

  end fileSplits

end ParquetFolder

private[catalog] object ParquetFolder:

  private lazy val processFileFooterCache: Boolean =
    val o = OptimizerOptions.fromSystem()
    o.isEnabled(Optimization.FolderFileFooterCache) && o.isEnabled(Optimization.ParquetFooterCache)

  /** The most scans whose row-group selection a shared folder keeps */
  val MaxSelections: Int = 8

  /** A file read by the parts of its row groups, open while some part hasn't finished */
  private[catalog] final class FileHolder(
      val source: ParquetSource,
      spec: ScanSpec,
      val groups: IndexedSeq[(Int, Long, Long)]
  ):
    private var file: ParquetFile = null
    private var remaining         = groups.size
    private var closed            = false

    private def open(): ParquetFile = synchronized {
      if file == null && !closed then
        file = source.openForScan(spec)
      file
    }

    /** Row group `g` as a batch; the file closes once every part has read its row group */
    def read(g: Int): Batch =
      val f =
        open() match
          case null =>
            throw IllegalStateException(
              s"${source.path} was closed before its row groups were read"
            )
          case f =>
            f
      try source.readRowGroup(f, g, spec)
      finally synchronized {
          remaining -= 1
          if remaining == 0 then
            close()
        }

    def close(): Unit = synchronized {
      closed = true
      if file != null then
        file.close()
        file = null
    }

  end FileHolder

  /**
    * Each file's value of partition key `column` as a Long (an integer, or a date in epoch days;
    * None for the default partition); None for a column that is no such key, or a string key
    */
  def partitionLongs(listing: FolderListing, column: String): Option[IndexedSeq[Option[Long]]] =
    val k = listing.keys.indexOf(column)
    if k < 0 then
      None
    else
      val vs = listing
        .values
        .map(_(k))
        .map {
          case null =>
            Some(None)
          case i: Int =>
            Some(Some(i.toLong))
          case l: Long =>
            Some(Some(l))
          case d: java.time.LocalDate =>
            Some(Some(d.toEpochDay))
          case _ =>
            None
        }
      Option.when(vs.forall(_.isDefined))(vs.map(_.get))

  /**
    * Whether `path` may name a folder of plain files: not an object store prefix, an Iceberg table
    * or a Delta table (checked once per source, before any listing)
    */
  def mayBePlain(path: String): Boolean =
    !path.contains("://") && !ParquetSource.isIcebergPath(path) && !isDelta(path)

  /**
    * Whether `path` may name a local folder or Iceberg table to read file by file: not an object
    * store prefix or a Delta table
    */
  def mayReadAsFiles(path: String): Boolean = !path.contains("://") && !isDelta(path)

  /**
    * The files of `listing` read as sources named `name`; None when there are none, or when a file
    * doesn't read as a single file with the folder's `columns` ([[ParquetSource.columnTypes]]:
    * names, and Parquet physical and logical types, which decide what a row filter can test). With
    * `evolved`, a file may hold only some of the columns. With `parallelFooters`
    * (`parallel_folder_footers`), the files' footers are read in parallel. With `fileFooterCache`
    * (`folder_file_footer_cache`), the files read their footers through [[ParquetFooterCache]] even
    * without `footerCache`. With `local`, the files are the snapshot's, at its versions
    */
  def open(
      name: String,
      listing: FolderListing,
      dataset: ParquetDataset,
      footerCache: Boolean,
      schema: Schema,
      columns: IndexedSeq[(String, Any)],
      evolved: Boolean = false,
      table: Boolean = false,
      reuse: IndexedSeq[ParquetSource] = IndexedSeq.empty,
      parallelFooters: Boolean = false,
      fileFooterCache: Boolean = processFileFooterCache,
      local: Option[LocalSnapshot] = None,
      binaryAsString: Boolean = false
  ): Option[ParquetFolder] =
    // The dataset's columns are the files' columns, then the partition keys
    val k           = listing.keys.size
    val fileColumns = columns.dropRight(k)
    // The keys' values must still have the source's key types (fixed when its schema was read)
    val keyTypes = schema.fields.takeRight(k).map(_.ptype)
    if listing.files.isEmpty || columns.takeRight(k).map(_._1) != listing.keys ||
      !listing.values.forall(_.zip(keyTypes).forall(hasType))
    then
      None
    else
      val files =
        if reuse.nonEmpty then
          reuse
        else
          listing
            .files
            .map((p, _) =>
              ParquetSource(
                name,
                if local.isDefined then
                  LocalSnapshot.pathOf(p)
                else
                  p
                ,
                footerCache || fileFooterCache,
                local = local,
                binaryAsString = binaryAsString
              )
            )
      if parallelFooters && reuse.isEmpty then
        TaskRunner.inParallel(TaskRunner.default, files.size) { i =>
          try
            if files(i).isSingleFile then
              files(i).columnTypes
          catch
            case _: Exception =>
              ()
        }
      val folder =
        if files.forall(f => f.isSingleFile && f.columnTypes == fileColumns) then
          Some(
            ParquetFolder(
              files,
              listing,
              dataset,
              schema,
              files.map(_ => Set.empty),
              false,
              table,
              pinned = local.isDefined
            )
          )
        else if evolved &&
          files.forall(f => f.isSingleFile && f.columnTypes.forall(fileColumns.contains))
        then
          // Each file's columns are some of the folder's, with the same types, in any order
          val names = fileColumns.map(_._1)
          Some(
            ParquetFolder(
              files,
              listing,
              dataset,
              schema,
              files.map(f => names.toSet -- f.columnTypes.map(_._1)),
              evolved = true,
              table,
              pinned = local.isDefined
            )
          )
        else
          None
      folder.foreach(_.parallelFooters = parallelFooters)
      folder
    end if

  end open

  /**
    * The files of `listing` (not partitioned) read as a schema-evolved folder of `schema`, each
    * file holding the columns of its column map (`columnMaps(i)`: folder column → its name and type
    * in file i) and reading the others as NULLs
    */
  def mapped(
      files: IndexedSeq[ParquetSource],
      listing: FolderListing,
      dataset: ParquetDataset,
      schema: Schema,
      columnMaps: IndexedSeq[Map[String, (String, PType)]]
  ): ParquetFolder =
    require(!listing.isPartitioned, "A mapped folder has no partition keys")
    val names = schema.names.toSet
    ParquetFolder(
      files,
      listing,
      dataset,
      schema,
      columnMaps.map(m => names -- m.keySet),
      evolved = true,
      columnMaps = columnMaps
    )

  /**
    * The files `path` lists now, with their partition values, and the dataset listing them (open,
    * for [[ParquetFolder]] or [[DatasetFiles]] to keep)
    */
  def listing(path: String): (FolderListing, ParquetDataset) = listing(
    ParquetSource.openDataset(path)
  )

  /** The files `ds` lists, with their partition values, and `ds` */
  def listing(ds: ParquetDataset): (FolderListing, ParquetDataset) =
    val keys = ds.partitionColumns.map(_.name)
    FolderListing(
      ds.files.map(f => (f.path, f.size)),
      keys,
      ds.files.map(f => keys.map(k => f.partitions.getOrElse(k, null)))
    ) -> ds

  /**
    * The conjuncts of `f` that refer to none of `columns` (None if no conjunct is left): a
    * row-group filter keeps only row groups that may match, so dropping a conjunct keeps more
    */
  def withoutColumns(f: ParquetFilter, columns: Set[String]): Option[ParquetFilter] =
    f match
      case ParquetFilter.And(a, b) =>
        (withoutColumns(a, columns), withoutColumns(b, columns)) match
          case (Some(x), Some(y)) =>
            Some(x && y)
          case (x, y) =>
            x.orElse(y)
      case other =>
        Option.when(!other.columnNames.exists(columns))(other)

  /** `f` with each column named `name(column)` */
  def renamed(f: ParquetFilter, name: String => String): ParquetFilter =
    f match
      case ParquetFilter.Compare(c, op, v) =>
        ParquetFilter.Compare(name(c), op, v)
      case ParquetFilter.IsNull(c) =>
        ParquetFilter.IsNull(name(c))
      case ParquetFilter.IsNotNull(c) =>
        ParquetFilter.IsNotNull(name(c))
      case ParquetFilter.In(c, values) =>
        ParquetFilter.In(name(c), values)
      case ParquetFilter.And(a, b) =>
        ParquetFilter.And(renamed(a, name), renamed(b, name))
      case ParquetFilter.Or(a, b) =>
        ParquetFilter.Or(renamed(a, name), renamed(b, name))
      case ParquetFilter.OneOf(c, values) =>
        ParquetFilter.OneOf(name(c), values)
      case ParquetFilter.Not(x) =>
        ParquetFilter.Not(renamed(x, name))

  /**
    * Row filter `f` for one file of a partitioned folder, with its leaves on partition keys decided
    * by the file's values (`value(column)`, Some for a partition key, its value null for the
    * default partition): None when no row of the file passes, Some(None) when every row does, and
    * otherwise the rest of the filter over the file's columns. A leaf is TRUE only for a non-null
    * value that it accepts, as the row filter tests a row's values
    */
  def decideKeys(f: ParquetFilter, value: String => Option[Any]): Option[Option[ParquetFilter]] =
    decide(f, value) match
      case Decided.True =>
        Some(None)
      case Decided.False =>
        None
      case Decided.Rest(r) =>
        Some(Some(r))

  private enum Decided:
    case True
    case False
    case Rest(f: ParquetFilter)

  private def decide(f: ParquetFilter, value: String => Option[Any]): Decided =
    inline def of(b: Boolean): Decided =
      if b then
        Decided.True
      else
        Decided.False
    def leaf(column: String)(test: Any => Boolean): Decided =
      value(column) match
        case Some(v) =>
          of(test(v))
        case None =>
          Decided.Rest(f)
    f match
      case ParquetFilter.And(a, b) =>
        (decide(a, value), decide(b, value)) match
          case (Decided.False, _) | (_, Decided.False) =>
            Decided.False
          case (Decided.True, y) =>
            y
          case (x, Decided.True) =>
            x
          case (Decided.Rest(x), Decided.Rest(y)) =>
            Decided.Rest(x && y)
      case ParquetFilter.Or(a, b) =>
        (decide(a, value), decide(b, value)) match
          case (Decided.True, _) | (_, Decided.True) =>
            Decided.True
          case (Decided.False, y) =>
            y
          case (x, Decided.False) =>
            x
          case (Decided.Rest(x), Decided.Rest(y)) =>
            Decided.Rest(x || y)
      case ParquetFilter.IsNull(c) =>
        leaf(c)(_ == null)
      case ParquetFilter.IsNotNull(c) =>
        leaf(c)(_ != null)
      case ParquetFilter.In(c, set) =>
        leaf(c)(v => v != null && set.contains(partitionLong(v, f)))
      case ParquetFilter.OneOf(c, values) =>
        leaf(c)(_ =>
          values.exists(k =>
            decide(ParquetFilter.Compare(c, ParquetFilter.Op.Eq, k), value) == Decided.True
          )
        )
      // Moved down to a leaf, since Decided.False doesn't tell false from unknown
      case ParquetFilter.Not(ParquetFilter.And(a, b)) =>
        decide(ParquetFilter.Or(ParquetFilter.Not(a), ParquetFilter.Not(b)), value)
      case ParquetFilter.Not(ParquetFilter.Or(a, b)) =>
        decide(ParquetFilter.And(ParquetFilter.Not(a), ParquetFilter.Not(b)), value)
      case ParquetFilter.Not(ParquetFilter.Not(x)) =>
        decide(x, value)
      case ParquetFilter.Not(ParquetFilter.IsNull(c)) =>
        decide(ParquetFilter.IsNotNull(c), value)
      case ParquetFilter.Not(ParquetFilter.IsNotNull(c)) =>
        decide(ParquetFilter.IsNull(c), value)
      case ParquetFilter.Not(x) =>
        leaf(x.columnNames.head)(v => v != null && decide(x, value) == Decided.False)
      case ParquetFilter.Compare(c, op, k) =>
        leaf(c) { v =>
          v != null && {
            val cmp =
              (v, k) match
                case (d: java.time.LocalDate, e: java.time.LocalDate) =>
                  d.compareTo(e)
                case (s: String, t: String) if op == ParquetFilter.Op.Eq =>
                  if s == t then
                    0
                  else
                    1
                case (_, _: Long | _: Int) =>
                  java.lang.Long.compare(partitionLong(v, f), ValueOps.toLong(k))
                case _ =>
                  undecidable(f)
            op match
              case ParquetFilter.Op.Eq =>
                cmp == 0
              case ParquetFilter.Op.Lt =>
                cmp < 0
              case ParquetFilter.Op.LtEq =>
                cmp <= 0
              case ParquetFilter.Op.Gt =>
                cmp > 0
              case ParquetFilter.Op.GtEq =>
                cmp >= 0
          }
        }
    end match

  end decide

  /** A non-null integer or date partition value as a Long (a date as its epoch day) */
  private def partitionLong(v: Any, f: ParquetFilter): Long =
    v match
      case i: Int =>
        i.toLong
      case l: Long =>
        l
      case d: java.time.LocalDate =>
        d.toEpochDay
      case _ =>
        undecidable(f)

  private def undecidable(f: ParquetFilter): Nothing =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException(s"A row filter on a partition key can't be decided by its values: ${f}")

  /** Whether partition value `v` (null for the default partition) is one of type `t` */
  private def hasType(v: Any, t: PType): Boolean =
    (v, t) match
      case (null, _) =>
        true
      case (_: Long, PType.Int64) | (_: Int, PType.Int32) =>
        true
      case (_: java.time.LocalDate, PType.Date) | (_: String, PType.Str) =>
        true
      case _ =>
        false

  /** A partition value as an engine value: a date as its epoch day */
  def engineValue(v: Any): Any =
    v match
      case d: java.time.LocalDate =>
        d.toEpochDay.toInt
      case other =>
        other

  /**
    * The type of a Hive partition key read as strings, from its values (null for the default
    * partition), as DuckDB's `hive_types_autocast` types them: BIGINT when every value is an
    * integer, DATE when every value is a `yyyy-MM-dd` date; None to keep strings
    */
  def partitionType(values: Seq[Any]): Option[ParquetType.Primitive] =
    val vs = values.collect { case s: String =>
      s
    }
    if vs.isEmpty || vs.size != values.count(_ != null) then
      None
    else if vs.forall(isInteger) then
      Some(ParquetType.INT64)
    else if vs.forall(isDate) then
      Some(ParquetType.DATE)
    else
      None

  private def isInteger(v: String): Boolean =
    v.nonEmpty && v.forall(c => c.isDigit || c == '-') && v.toLongOption.isDefined

  private def isDate(v: String): Boolean =
    v.length == 10 && v(4) == '-' && v(7) == '-' && (
      try
        java.time.LocalDate.parse(v)
        true
      catch
        case _: Exception =>
          false
    )

  private def isDelta(path: String): Boolean =
    try
      FileSystem.isDirectory(IOPath.parse(s"${path.stripSuffix("/")}/_delta_log"))
    catch
      case _: Exception =>
        false

end ParquetFolder
