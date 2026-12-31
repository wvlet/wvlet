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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.engine.EngineQueryStream
import wvlet.lang.engine.SpooledResult
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps
import wvlet.uni.log.LogSupport

import scala.collection.immutable.ListMap

sealed trait QueryResult:
  def isEmpty: Boolean          = this eq QueryResult.empty
  override def toString: String = toPrettyBox()
  def toPrettyBox(maxWidth: Option[Int] = None, maxColWidth: Int = 150): String = QueryResultPrinter
    .print(this, PrettyBoxFormat(maxWidth, maxColWidth))

  def toTSV: String                    = QueryResultPrinter.print(this, TSVFormat)
  def getError: Option[Throwable]      = None
  def getWarning: Option[String]       = None
  def hasError: Boolean                = getError.isDefined
  def isWarning: Boolean               = getWarning.isDefined
  def isTest: Boolean                  = false
  def isSuccess: Boolean               = !hasError
  def isSuccessfulQueryResult: Boolean = isSuccess && !isTest && !isWarning

  def getAllErrors: Seq[Throwable] = Seq.empty

  /** The results of the statements in order, without the lists around them */
  def flatten: Seq[QueryResult] = Seq(this)

  /** The rows of the last statement that returned rows */
  def lastTableRows: Option[TableRows] = flatten
    .reverseIterator
    .collectFirst { case t: TableRows =>
      t
    }

object QueryResult:
  object empty extends QueryResult
  def fromList(lst: List[QueryResult]): QueryResult =
    lst.filter(!_.isEmpty) match
      case Nil =>
        QueryResult.empty
      case r :: Nil =>
        r
      case lst =>
        QueryResultList(lst)

case class QueryResultList(list: Seq[QueryResult]) extends QueryResult:
  override def getError: Option[Throwable] =
    val errors = list.map(_.getError).filter(_.isDefined)
    if errors.isEmpty then
      None
    else
      Some(errors.head.get)

  override def getWarning: Option[String] =
    val warnings = list.map(_.getWarning).filter(_.isDefined).map(_.get)
    if warnings.isEmpty then
      None
    else
      Some(warnings.mkString("\n"))

  override def getAllErrors: Seq[Throwable] = list.flatMap(_.getAllErrors)
  override def flatten: Seq[QueryResult]    = list.flatMap(_.flatten)

/** Where the values of a result come from, which decides what an exact test can compare */
enum ValueSource:
  /** Values of the in-process engine */
  case Engine

  /** Values read through JDBC */
  case Jdbc

  /** Values that may have become text. An exact test of them fails */
  case Text

/**
  * Rows of a query, keyed by column name. `positionalRows` holds the same rows by column position
  * when column names repeat (e.g. `select a.name, b.name`), where the maps keep only one of the
  * values. Build one with [[TableRows.ofPositional]] and read every column with [[valueRows]]
  */
case class TableRows(
    schema: RelationType,
    rows: Seq[ListMap[String, Any]],
    totalRows: Int,
    positionalRows: Option[Seq[IndexedSeq[Any]]] = None,
    /** The query stopped early: it has more than `totalRows` rows */
    hasMoreRows: Boolean = false,
    /** What the values of the rows still tell about the values of the query */
    valueSource: ValueSource = ValueSource.Text
) extends QueryResult:
  def isTruncated: Boolean = hasMoreRows || rows.size < totalRows

  /** The rows as one value per column of the schema, in its order */
  def valueRows: Seq[IndexedSeq[Any]] = positionalRows.getOrElse {
    val names = schema.fields.map(_.name.name).toIndexedSeq
    // Looking a name up scans the ListMap, so rows in the schema's order are read as they are
    rows.map { row =>
      if row.keysIterator.sameElements(names) then
        row.valuesIterator.toIndexedSeq
      else
        names.map(row.getOrElse(_, null))
    }
  }

  /** The same result with only its first n rows */
  def take(n: Int): TableRows =
    if rows.size <= n then
      this
    else
      copy(rows = rows.take(n), positionalRows = positionalRows.map(_.take(n)))

  /** The total as text: `12 rows`, or `10,000+ rows` when the query stopped early */
  def rowCountText: String =
    f"${totalRows}%,d${
        if hasMoreRows then
          "+"
        else
          ""
      } rows"

  /** One JSON object per row, keyed by name: a repeated column name keeps one of its values */
  def toJsonLines: String =
    val codec     = summon[Weaver[ListMap[String, Any]]]
    val jsonLines = rows
      .map { row =>
        codec.toJson(row)
      }
      .mkString("\n")
    jsonLines

end TableRows

object TableRows:
  /** A result of rows by column position, which are kept when the schema repeats a column name */
  def ofPositional(
      schema: RelationType,
      rows: Seq[IndexedSeq[Any]],
      totalRows: Int,
      hasMoreRows: Boolean = false,
      valueSource: ValueSource = ValueSource.Text
  ): TableRows =
    val names = schema.fields.map(_.name.name)
    TableRows(
      schema,
      rows.map(row => ListMap.from(names.iterator.zip(row.iterator))),
      totalRows,
      positionalRows = Option.when(names.distinct.size < names.size)(rows),
      hasMoreRows = hasMoreRows,
      valueSource = valueSource
    )

  /**
    * Adapt a cross-platform [[wvlet.lang.compiler.connector.QueryResult]] (from
    * `SqlConnector.execute`) into the runner's [[TableRows]]. Rows come back as
    * `Seq[Option[String]]`, one value per declared column. `None` cells map to `null` to match the
    * JDBC path, where `rs.getString` + `wasNull()` produces the same effective representation.
    */
  def fromCrossPlatformResult(
      r: wvlet.lang.compiler.connector.QueryResult,
      rowLimit: Int
  ): TableRows =
    val outputType = DataType.SchemaType(None, Name.NoTypeName, r.columns.toList)
    val rows       =
      r.rows.iterator.take(rowLimit).map(_.values.map(v => v.orNull: Any).toIndexedSeq).toList
    ofPositional(outputType, rows, r.rowCount)

end TableRows

case class WarningResult(msg: String, loc: SourceLocation) extends QueryResult:
  override def getWarning: Option[String] = Some(msg)

case class ErrorResult(e: Throwable) extends QueryResult:
  override def getError: Option[Throwable]  = Some(e)
  override def getAllErrors: Seq[Throwable] = Seq(e)

case class TestSuccess(msg: String, loc: SourceLocation) extends QueryResult:
  override def isTest: Boolean = true

case class TestFailure(msg: String, loc: SourceLocation) extends QueryResult:
  override val getError: Option[Throwable]  = Some(StatusCode.TEST_FAILED.newException(msg, loc))
  override def isTest: Boolean              = true
  override def getAllErrors: Seq[Throwable] = getError.toList

/**
  * The result of executing a single flow stage
  *
  * @param name
  *   The stage name
  * @param state
  *   The terminal state the stage reached
  * @param attempts
  *   The number of execution attempts made (0 for skipped/cancelled stages)
  * @param error
  *   The last error if the stage failed, or if a build was cancelled at it
  * @param table
  *   The run-scoped table holding the materialized stage result (for successful stages)
  * @param action
  *   What a build did with an incremental model, e.g. `no data` or `full (first build)`, or the
  *   warning of a data test
  * @param isTest
  *   Whether this is a data test of a build, not a stage with rows
  * @param rows
  *   The rows of the table that a build wrote, when the engine knows them, or of the query of a
  *   data test that didn't pass
  * @param elapsedMillis
  *   The time from the first attempt to the end
  */
case class StageResult(
    name: String,
    state: StageState,
    attempts: Int,
    error: Option[Throwable] = None,
    table: Option[String] = None,
    action: Option[String] = None,
    isTest: Boolean = false,
    rows: Option[Long] = None,
    elapsedMillis: Option[Long] = None
)

object StageResult:
  /** A step of a build that a cancel request stopped, or kept from starting */
  private[runner] def cancelledInBuild(name: String, attempts: Int): StageResult = StageResult(
    name,
    StageState.Cancelled,
    attempts,
    error = Some(StatusCode.QUERY_CANCELLED.newException("The build was cancelled"))
  )

/**
  * The result of executing a flow with the stage execution model. The flow is considered failed
  * when any of its stages ends in the failed state, and a build also when one was cancelled
  *
  * @param flowName
  *   The name of the executed flow
  * @param runId
  *   A unique identifier of this flow run, used to scope stage materializations
  * @param stageResults
  *   Per-stage results in stage definition order
  */
case class FlowExecutionResult(flowName: String, runId: String, stageResults: List[StageResult])
    extends QueryResult:
  def stageResult(stageName: String): Option[StageResult] = stageResults.find(_.name == stageName)

  /** Whether a request ended the run before its last stage */
  def isCancelled: Boolean = stageResults.exists(_.state == StageState.Cancelled)

  override def getError: Option[Throwable]  = getAllErrors.headOption
  override def getAllErrors: Seq[Throwable] = stageResults
    .filter(r => r.state == StageState.Failed || r.state == StageState.Cancelled)
    .flatMap(_.error)

  /**
    * The result of a build, where a cancelled step is an error: the build must publish nothing. A
    * cancelled step of another flow has no error
    */
  private[runner] def withCancelledAsErrors: FlowExecutionResult = copy(stageResults =
    stageResults.map { r =>
      if r.state == StageState.Cancelled then
        StageResult.cancelledInBuild(r.name, r.attempts)
      else
        r
    }
  )

/**
  * All rows of an engine query, held for a reader that reads them once after the query ended: in
  * memory up to a budget, and on disk past it ([[SpooledResult]]). Values are the runner's external
  * values, as in [[wvlet.lang.runner.TableRows]]. The reader closes it, which deletes its files
  */
class SpooledRows(val schema: RelationType, result: SpooledResult)
    extends QueryResult
    with AutoCloseable:
  /** The rows of the query */
  def rowCount: Long = result.rowCount

  /** The rows by column position, converted as they are read. Reading after [[close]] fails */
  def rows: Iterator[IndexedSeq[Any]] = result.batches.flatMap(SpooledRows.rowsOf(result.schema, _))

  /** The names of the columns, as the engine gives them */
  private[runner] def names: Seq[String] = result.schema.names

  /** The rows by column position, with each value converted by `convert` as they are read */
  private[runner] def rowsWith(convert: (Any, PType) => Any): Iterator[IndexedSeq[Any]] = result
    .batches
    .flatMap(SpooledRows.rowsOf(result.schema, _, convert))

  /** Write the rows as Arrow IPC streams of about `targetBytes` each ([[ResultArrow]]) */
  def writeArrow(targetBytes: Long, emit: (Array[Byte], Long) => Unit): Unit = ResultArrow
    .encodeBatches(result.schema, result.batches, targetBytes, emit)

  /** Hand every batch to `sink` */
  def consumeInto(sink: ResultSink): ConsumedRows =
    val batches = result.batches
    sink.consume(
      result.schema,
      () =>
        if batches.hasNext then
          batches.next()
        else
          null
    )
    ConsumedRows(schema)

  override def close(): Unit = result.close()

  // Printing must not read the rows, which only the reader reads
  override def toString: String = s"${rowCount} rows (spooled)"

end SpooledRows

object SpooledRows:
  /** The rows of `b` by column position, as the runner's external values */
  private[runner] def rowsOf(
      schema: Schema,
      b: Batch,
      convert: (Any, PType) => Any = ValueOps.toExternal(_, _)
  ): Iterator[IndexedSeq[Any]] =
    val types   = schema.types
    val columns = b.columns
    Iterator
      .range(0, b.size)
      .map(i => IndexedSeq.tabulate(columns.length)(c => convert(columns(c).get(i), types(c))))

/**
  * The rows of a query still running in the engine, pulled one batch at a time by one reader
  * ([[EngineQueryStream]]). [[spool]] moves the remaining rows to a [[SpooledResult]], e.g. before
  * the engine runs another query. Calls must not run concurrently, except [[cancel]]
  */
class StreamedRows(
    val schema: RelationType,
    stream: EngineQueryStream,
    onQueryEnd: () => Unit = () => ()
) extends QueryResult
    with AutoCloseable:
  private var spooled: SpooledResult | Null          = null
  private var spooledBatches: Iterator[Batch] | Null = null
  private var spoolError: Throwable | Null           = null
  private var queryEnded                             = false

  private def endQuery(): Unit =
    if !queryEnded then
      queryEnded = true
      onQueryEnd()

  @volatile
  private var cancelled = false

  /** Whether [[cancel]] was called while the rows still come from the running query */
  def isCancelled: Boolean = cancelled && spooled == null && spoolError == null && stream.isRunning

  /** The rows of the next batch, or null after the last one */
  def nextBatch(): Iterator[IndexedSeq[Any]] | Null =
    if spoolError != null then
      throw spoolError.nn
    val b: Batch | Null =
      if spooledBatches == null then
        val next = stream.next()
        if next == null then
          endQuery()
        next
      else if spooledBatches.nn.hasNext then
        spooledBatches.nn.next()
      else
        null
    if b == null then
      null
    else
      SpooledRows.rowsOf(stream.schema, b.nn)

  /**
    * Run the query to its end, keeping the remaining rows up to `memoryBudgetBytes` in memory and
    * the rest on disk. A failure is raised by the next [[nextBatch]]
    */
  def spool(memoryBudgetBytes: Long, directory: Option[String]): Unit =
    if spooled == null && spoolError == null then
      try
        val s = stream.spoolRest(memoryBudgetBytes, directory)
        spooled = s
        spooledBatches = s.batches
      catch
        case e: Throwable =>
          spoolError = e
      finally
        endQuery()

  /** Mark the query cancelled by its reader, who then closes it */
  def cancel(): Unit = cancelled = true

  override def close(): Unit =
    spooledBatches = null
    if spooled != null then
      spooled.nn.close()
    stream.close()
    endQuery()

  // Printing must not read the rows, which only the reader reads
  override def toString: String = "rows (streamed)"

end StreamedRows

/**
  * Takes the batches of a statement's last query from the in-process engine as they come
  * ([[PlanExecutor.FinalQueryOutput.Consumed]]), e.g. the server's native protocol, which encodes
  * them for its clients while the query runs
  */
trait ResultSink:
  /**
    * Read the query's output with `next`, which returns null after the last batch. Called once, on
    * the query's thread, while the query runs; the batches are valid only during the call
    */
  def consume(schema: Schema, next: () => Batch | Null): Unit

/** The result of a query whose rows went to a [[ResultSink]] */
class ConsumedRows(val schema: RelationType) extends QueryResult:
  // Printing must not read the rows, which the sink took
  override def toString: String = "rows (consumed)"
