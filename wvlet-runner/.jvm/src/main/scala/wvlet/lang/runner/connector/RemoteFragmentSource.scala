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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.codegen.KeyFilterSQL
import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.query.QueryAudit
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.remote.DuckDBFileAccess
import wvlet.lang.connector.CatalogProvider
import wvlet.lang.connector.Connector
import wvlet.lang.connector.DBConnector
import wvlet.lang.engine.catalog.JsonRows
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StringRows
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.expr.NameExpr
import wvlet.uni.log.LogSupport

import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * The rows of one remote query, read by the wvlet engine as a table. Each scan runs the query on
  * the connector when the engine first reads from it, and streams its result as typed batches.
  * Values arrive as text and are parsed into the column types of `schema` (the compile-time schema
  * when known), so decimals stay exact. `close` stops every scan still open
  */
trait RemoteFragmentSource extends TableSource with AutoCloseable:
  /** The connector the fragment runs on */
  def site: String

  /** The fragment as the connector receives it: SQL text, or a table name for source connectors */
  def fragment: String

  override def explainDetail(indent: Int): Option[String] = Some(
    s"${" " * indent}remote ${site}: ${fragment}"
  )

object RemoteFragmentSource:

  /**
    * A source reading every row of a connector's table. Columns follow `schemaFields` (the
    * compile-time table schema) when given; otherwise they come from the connector's result
    */
  def ofTable(
      source: Connector,
      name: String,
      qualifiedName: List[String],
      schemaFields: Seq[NamedType]
  ): RemoteFragmentSource =
    val declared =
      Option.when(schemaFields.nonEmpty)(
        Schema(
          schemaFields.map(f => Field(f.name.name, StringRows.ptypeOf(f.dataType))).toIndexedSeq
        )
      )
    val strings = stringColumns(schemaFields)
    source match
      case db: DBConnector =>
        val sql = SourceTableStaging.selectAll(db, qualifiedName)
        db.sqlConnector match
          case Some(sc) =>
            TrinoFragmentSource(name, db.name, sql, sc, declared, stringColumns = strings)
          case None =>
            JdbcFragmentSource(name, db.name, sql, db, declared, stringColumns = strings)
      case other if other.keyedTables.isDefined =>
        ofKeyedTable(other, name, qualifiedName.last, schemaFields, None, KeyAccess.all)
      case other =>
        other.catalog match
          case Some(catalog) =>
            CatalogFragmentSource(name, other.name, qualifiedName.last, catalog, declared)
          case None =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Connector '${other.name}' (${other.connectorType}) exposes no tables to read"
              )

  end ofTable

  /**
    * A source reading the rows of a keyed table that `access` finds, in `txn` when given (shared by
    * the scans of one statement), else in a transaction of its own. `mirror` is the table's mirror,
    * whose statistics tell which scans read few rows by key
    */
  def ofKeyedTable(
      source: Connector,
      name: String,
      table: String,
      schemaFields: Seq[NamedType],
      txn: Option[SharedKeyedTransaction],
      access: KeyAccess,
      mirror: Option[TableSource] = None
  ): KeyedFragmentSource =
    val store = source
      .keyedTables
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Connector '${source.name}' has no keyed tables")
      )
    val t = store
      .table(table)
      .getOrElse(
        throw StatusCode
          .TABLE_NOT_FOUND
          .newException(s"Table '${table}' is not found in ${source.name}")
      )
    val declared =
      Option.when(schemaFields.nonEmpty)(
        Schema(
          schemaFields.map(f => Field(f.name.name, StringRows.ptypeOf(f.dataType))).toIndexedSeq
        )
      )
    KeyedFragmentSource(
      name,
      source.name,
      t,
      txn.getOrElse(SharedKeyedTransaction(store)),
      access,
      declared,
      mirror
    )

  end ofKeyedTable

  /**
    * A source reading the rows of `sql` from a SQL connector, typed by `schemaFields`. Rows count
    * against `budget` when given. `estimate` gives the connector's estimate of the result, read
    * when the engine plans a scan of it. With `parquet`, DuckDB parts are read through temporary
    * Parquet files. `sendsKeys` lets scans write the build keys of joins above into the query, so
    * only when the data boundary lets the rows behind them go to this connector. `aliases` are the
    * columns that `sql` names itself, unlike those named by the tables it reads
    */
  def ofSQL(
      source: DBConnector,
      name: String,
      sql: String,
      schemaFields: Seq[NamedType],
      budget: Option[RemoteRowBudget],
      estimate: () => RemoteEstimate = () => RemoteEstimate.unknown,
      parquet: Boolean = false,
      sendsKeys: Boolean = false,
      aliases: Set[String] = Set.empty
  ): RemoteFragmentSource =
    val declared =
      Option.when(schemaFields.nonEmpty)(
        Schema(
          schemaFields.map(f => Field(f.name.name, StringRows.ptypeOf(f.dataType))).toIndexedSeq
        )
      )
    val strings = stringColumns(schemaFields)
    source.sqlConnector match
      case Some(sc) =>
        TrinoFragmentSource(
          name,
          source.name,
          sql,
          sc,
          declared,
          budget,
          estimate,
          strings,
          sendsKeys
        )
      case None if parquet && ParquetPartTransport.supports(source) =>
        JdbcFragmentSource(
          name,
          source.name,
          sql,
          source,
          declared,
          budget,
          estimate,
          strings,
          parquetColumns(schemaFields),
          sendsKeys
        )
      case None =>
        JdbcFragmentSource(
          name,
          source.name,
          sql,
          source,
          declared,
          budget,
          estimate,
          strings,
          sendsKeys = sendsKeys,
          aliases = aliases
        )
    end match

  end ofSQL

  /**
    * The columns declared as strings (varchar, char), which a scan may compare with string keys.
    * Other types the engine reads as strings (uuid, json, timestamps with zones) are left out, as
    * comparing them with a string literal may fail or differ on the connector
    */
  private def stringColumns(fields: Seq[NamedType]): Set[String] =
    def isString(t: DataType): Boolean =
      t match
        case n: NamedType =>
          isString(n.dataType)
        case DataType.StringType | _: DataType.VarcharType | _: DataType.CharType =>
          true
        case _ =>
          false
    fields.filter(f => isString(f.dataType)).map(_.name.name).toSet

  /**
    * The columns whose Parquet values, as DuckDB writes them, are the values the text rows give:
    * integers, double, decimal, boolean, date, timestamp without a zone, and strings. A `real` is
    * widened differently (1.1 becomes 1.100000023841858), and other types (uuid, json, zoned
    * timestamps, hugeint, nested types) are written in other layouts
    */
  private def parquetColumns(fields: Seq[NamedType]): Set[String] =
    def exact(t: DataType): Boolean =
      t match
        case n: NamedType =>
          exact(n.dataType)
        case t: DataType.TimestampType =>
          !t.withTimeZone
        case DataType.ByteType | DataType.ShortType | DataType.IntType | DataType.LongType |
            DataType.DoubleType | DataType.BooleanType | DataType.DateType |
            _: DataType.DecimalType =>
          true
        case _ =>
          false
    fields.filter(f => exact(f.dataType)).map(_.name.name).toSet ++ stringColumns(fields)

end RemoteFragmentSource

/**
  * The rows a statement may read from one connector into the wvlet engine (`maxRemoteRows`). Every
  * part of the statement on that connector counts against it; reading past it fails the statement,
  * with `hint` naming what else would lower the rows read
  */
class RemoteRowBudget(val site: String, val limit: Long, val hint: String = ""):
  private val fetched = AtomicLong(0)

  /** The rows read so far */
  def fetchedRows: Long = fetched.get()

  /** Count `rows` read for `fragment`, and fail when the statement read more than the limit */
  def add(rows: Long, fragment: String): Unit =
    if fetched.addAndGet(rows) > limit then
      throw StatusCode
        .RESOURCE_EXHAUSTED
        .newException(
          s"The statement read more than ${limit} rows from connector '${site}'. Add a filter, " +
            s"or raise maxRemoteRows in the connector's profile entry${hint}\n[sql]\n${fragment}"
        )

/** An open remote query: its batches, how to release it, and how to stop it from another thread */
case class OpenedFragment(batches: Iterator[Batch], handle: AutoCloseable, cancel: () => Unit)

/**
  * A fragment run as SQL on a connector. Scans select the requested columns by name from the
  * fragment, so batches follow `schema` whatever order the connector returns. The build keys of
  * hash joins above ([[ScanSpec.keyFilters]], over integer and date columns) become a `where`
  * condition of the scan's query ([[KeyFilterSQL]]), so the connector returns only rows that may
  * match. So do string build keys ([[ScanSpec.stringKeyFilters]]) over `stringColumns`, the columns
  * declared as strings. Keys are rows of the join's other inputs, so a scan takes them only with
  * `sendsKeys`. `aliases` are the columns that the fragment names itself
  */
abstract class SqlFragmentSource(
    declared: Option[Schema],
    budget: Option[RemoteRowBudget],
    estimate: () => RemoteEstimate,
    stringColumns: Set[String] = Set.empty,
    sendsKeys: Boolean = false,
    aliases: Set[String] = Set.empty
) extends RemoteFragmentSource
    with LogSupport:

  // Scans run on engine threads, so statements carry the audit of the query that created the source
  private val audit = QueryAudit.current

  /** Run `query` and return its rows as batches laid out as `schema` */
  protected def open(query: String, schema: Schema): OpenedFragment

  /** The schema of the fragment's result, from the connector */
  protected def resultSchema(): Schema

  /** The SQL dialect of the connector */
  protected def dialect: DBType

  override def takesKeyFilters: Boolean = sendsKeys

  override def canRowFilterOn(column: String): Boolean = keyTypeOf(column).isDefined

  override def takesStringKeys(column: String): Boolean =
    stringColumns.contains(column) && {
      val i = schema.names.indexOf(column)
      i >= 0 && schema(i).ptype == PType.Str
    }

  private def keyTypeOf(column: String): Option[KeyFilterSQL.KeyType] =
    schema.names.indexOf(column) match
      case -1 =>
        None
      case i =>
        schema(i).ptype match
          case PType.Int32 | PType.Int64 =>
            Some(KeyFilterSQL.KeyType.Integer)
          case PType.Date =>
            Some(KeyFilterSQL.KeyType.Date)
          case _ =>
            None

  /** The name of an output column of the fragment as the connector stores it, to be quoted */
  private def storedName(column: String): String =
    if dialect.storesNamesInUpperCase && aliases.contains(column) &&
      NameExpr.fromString(column).toSQLAttributeName(dialect.identifierQuote) == column
    then
      column.toUpperCase(Locale.ROOT)
    else
      column

  /** The query of a scan selecting `selected` from the fragment, with the scan's key filters */
  private[connector] def scanQuery(selected: String, spec: ScanSpec): String =
    val keys =
      spec
        .keyFilters
        .flatMap { k =>
          keyTypeOf(k.column).flatMap(t =>
            KeyFilterSQL.condition(storedName(k.column), t, k.min, k.max, k.keys, dialect)
          )
        } ++
        spec
          .stringKeyFilters
          .filter(k => takesStringKeys(k.column))
          .flatMap(k => KeyFilterSQL.stringCondition(storedName(k.column), k.keys, dialect))
    val where =
      if keys.isEmpty then
        ""
      else
        s" where ${keys.mkString(" and ")}"
    s"select ${selected} from (${fragment}) as wv_fragment${where}"

  override lazy val schema: Schema = declared.getOrElse(
    QueryAudit.withCurrent(audit)(resultSchema())
  )

  override def estimatedRows: Option[Long] = estimate().rows

  override def estimatedDistinct(column: String): Option[Double] =
    val e = estimate()
    e.distinct.get(column).map(d => e.rows.fold(d)(r => d.min(r.toDouble)))

  override def explainDetail(indent: Int): Option[String] = Some(
    s"${" " * indent}remote ${site} (${estimate().describe}): ${UrlRedaction.redact(fragment)}"
  )

  private val handles = ConcurrentHashMap.newKeySet[AutoCloseable]()

  override def scan(spec: ScanSpec): Iterator[Batch] =
    val columns = spec.columns.getOrElse(schema.names)
    val scanned = Schema(columns.map(c => schema(schema.names.indexOf(c))).toIndexedSeq)
    // A scan of no columns (e.g. for count(*)) still needs one column to count rows
    val selected =
      if columns.isEmpty then
        "1"
      else
        columns.map(c => dialect.identifierQuote(storedName(c))).mkString(", ")
    val query = scanQuery(selected, spec)
    new Iterator[Batch]:
      private var opened: Option[OpenedFragment]  = None
      private var onCancel: Option[AutoCloseable] = None
      private var finished                        = false

      private def batches: Iterator[Batch] =
        opened
          .getOrElse {
            val o = QueryAudit.withCurrent(audit)(open(query, scanned))
            handles.add(o.handle)
            opened = Some(o)
            // A cancelled statement waits for this scan, which may block on the remote query
            onCancel = Option(QueryToken.current).map(_.onCancel(o.cancel))
            o
          }
          .batches

      override def hasNext: Boolean =
        !finished && {
          val more =
            try
              batches.hasNext
            catch
              case e: Throwable =>
                finish()
                throw e
          if !more then
            finish()
          more
        }

      override def next(): Batch =
        if !hasNext then
          Iterator.empty.next()
        val b = batches.next()
        budget.foreach(_.add(b.size, fragment))
        b

      private def finish(): Unit =
        finished = true
        onCancel.foreach(_.close())
        opened.foreach(o => closeHandle(o.handle))
    end new

  end scan

  private def closeHandle(h: AutoCloseable): Unit =
    if handles.remove(h) then
      try
        h.close()
      catch
        case NonFatal(e) =>
          warn(s"Failed to close a query on ${site}: ${e.getMessage}")

  override def close(): Unit = handles.asScala.toList.foreach(closeHandle)

end SqlFragmentSource

/**
  * A fragment run on a JDBC connector (DuckDB, Snowflake, ...) on a session of its own, reading the
  * result set [[ResultSetBatches.batchSize]] rows at a time. A DuckDB scan reading only
  * `parquetColumns` is read through a temporary Parquet file ([[ParquetPartTransport]]) instead,
  * unless the file's types don't convert exactly
  */
class JdbcFragmentSource(
    val name: String,
    val site: String,
    val fragment: String,
    db: DBConnector,
    declared: Option[Schema] = None,
    budget: Option[RemoteRowBudget] = None,
    estimate: () => RemoteEstimate = () => RemoteEstimate.unknown,
    stringColumns: Set[String] = Set.empty,
    parquetColumns: Set[String] = Set.empty,
    sendsKeys: Boolean = false,
    aliases: Set[String] = Set.empty
) extends SqlFragmentSource(declared, budget, estimate, stringColumns, sendsKeys, aliases):

  override protected def dialect: DBType = db.dbType

  @volatile
  private var textOnly = parquetColumns.isEmpty

  /** Whether scans still read the part through Parquet files */
  private[connector] def readsParquet: Boolean = !textOnly

  override protected def open(query: String, schema: Schema): OpenedFragment =
    if textOnly || !schema.names.forall(parquetColumns) then
      openText(query, schema)
    else
      // The copy writes the whole part before the engine counts rows, so stop it past the budget
      val bounded =
        budget.fold(query) { b =>
          s"select * from (${query}) as _wv_part limit ${(b.limit - b.fetchedRows)
              .max(0)
              .min(Long.MaxValue - 1) + 1}"
        }
      ParquetPartTransport
        .open(db, bounded, schema)
        .getOrElse {
          textOnly = true
          openText(query, schema)
        }

  override protected def resultSchema(): Schema =
    db.runQuery(s"select * from (${fragment}) as wv_fragment limit 0")(ResultSetBatches.schemaOf)

  private def openText(query: String, schema: Schema): OpenedFragment =
    val conn                           = db.newSession
    var running: Option[AutoCloseable] = None
    try
      val stmt = conn.createStatement()
      // JDBC blocks in executeQuery until the first rows, so stop it from there on cancel
      running = Option(QueryToken.current).map(_.onCancel(() => stmt.cancel()))
      // A hint some drivers ignore or reject; result sets stream either way
      try
        stmt.setFetchSize(ResultSetBatches.batchSize)
      catch
        case NonFatal(_) =>
      val rs                    = stmt.executeQuery(query)
      val handle: AutoCloseable =
        () =>
          try
            running.foreach(_.close())
            rs.close()
          finally
            try stmt.close()
            finally conn.close()
      OpenedFragment(ResultSetBatches.batchesOf(rs, schema), handle, () => stmt.cancel())
    catch
      case e: Throwable =>
        running.foreach(_.close())
        conn.close()
        throw DuckDBFileAccess.deniedError(e).getOrElse(e)

end JdbcFragmentSource

/**
  * A fragment submitted to an HTTP query engine (Trino), reading one result page at a time. Closing
  * a scan before its end cancels the query
  */
class TrinoFragmentSource(
    val name: String,
    val site: String,
    val fragment: String,
    sc: SqlConnector,
    declared: Option[Schema] = None,
    budget: Option[RemoteRowBudget] = None,
    estimate: () => RemoteEstimate = () => RemoteEstimate.unknown,
    stringColumns: Set[String] = Set.empty,
    sendsKeys: Boolean = false
) extends SqlFragmentSource(declared, budget, estimate, stringColumns, sendsKeys):

  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  override protected def dialect: DBType = DBType.Trino

  override protected def resultSchema(): Schema =
    val result = sc.execute(s"select * from (${fragment}) as wv_fragment limit 0")
    StringRows.schemaOf(result.columns.map(c => c.name.name -> c.dataType))

  override protected def open(query: String, schema: Schema): OpenedFragment =
    val handle  = sc.submit(query)
    val batches = handle
      .batches()
      .filter(_.rows.nonEmpty)
      .map(page => StringRows.toBatch(schema, page.rows.map(_.values), sc.sendsBase64))
    OpenedFragment(batches, handle, () => handle.close())

end TrinoFragmentSource

/**
  * A table of a source connector (e.g. Slack), read once through its catalog as JSON rows and held
  * in memory, with values converted to the column types of `schema`
  */
class CatalogFragmentSource(
    val name: String,
    val site: String,
    val fragment: String,
    catalog: CatalogProvider,
    declared: Option[Schema] = None
) extends RemoteFragmentSource:

  private lazy val table: MemTable = JsonRows.toMemTable(
    name,
    catalog.scan(fragment).iterator,
    declared
  )

  override lazy val schema: Schema = declared.getOrElse(table.schema)

  override def estimatedRows: Option[Long] = table.estimatedRows

  override def noNulls(column: String): Boolean = table.noNulls(column)

  override def scan(spec: ScanSpec): Iterator[Batch] = Iterator
    .single(())
    .flatMap(_ => table.scan(spec))

  override def close(): Unit = ()

end CatalogFragmentSource
