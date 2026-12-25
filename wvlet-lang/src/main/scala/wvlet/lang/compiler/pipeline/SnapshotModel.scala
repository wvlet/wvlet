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
package wvlet.lang.compiler.pipeline

import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.codegen.KeyFilterSQL
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * How a `snapshot` model finds the rows that changed in its source
  *
  * @param updatedAt
  *   The column holding the time a row was last updated (`updated_at:`). None compares columns
  * @param compare
  *   The columns to compare (`compare:`). Empty compares every column that isn't in the key
  * @param closeDeleted
  *   Whether a row that left the source gets an end time (`deleted_rows: 'close'`, the default) or
  *   stays current (`'ignore'`)
  */
case class SnapshotConfig(
    updatedAt: Option[String] = None,
    compare: List[String] = Nil,
    closeDeleted: Boolean = true
):
  def withUpdatedAt(column: String): SnapshotConfig      = copy(updatedAt = Some(column))
  def noUpdatedAt(): SnapshotConfig                      = copy(updatedAt = None)
  def withCompare(columns: List[String]): SnapshotConfig = copy(compare = columns)
  def withCloseDeleted(close: Boolean): SnapshotConfig   = copy(closeDeleted = close)

object SnapshotConfig:
  val UpdatedAt: String   = "updated_at"
  val Compare: String     = "compare"
  val DeletedRows: String = "deleted_rows"

  /** The config keys that only `snapshot` models take */
  val keys: Set[String] = Set(UpdatedAt, Compare, DeletedRows)

/**
  * The history a `snapshot` model keeps: one row per version of a source row, valid from
  * `valid_from` until `valid_to`, which is NULL in the current version
  */
object SnapshotModel:
  val ValidFrom: String = "valid_from"
  val ValidTo: String   = "valid_to"

  private val timestamp = DataType.TimestampType(
    DataType.TimestampField.TIMESTAMP,
    withTimeZone = false
  )

  /**
    * The model's query with the validity columns, as the first build of its table: every row is
    * current. References to the model are typed by it, and read it outside a build
    */
  def withValidity(q: Query, config: SnapshotConfig): Query =
    def column(name: String, e: Expression) = SingleColumn(
      UnquotedIdentifier(name, NoSpan),
      Cast(e, timestamp, span = NoSpan),
      NoSpan
    )
    q.body match
      case Validity(_) =>
        q
      case body =>
        val from = config
          .updatedAt
          .map(NameExpr.fromString(_, NoSpan))
          .getOrElse(CurrentTimestamp(None, NoSpan))
        val query = q.copy(body =
          AddColumnsToRelation(
            body,
            List(column(ValidFrom, from), column(ValidTo, NullLiteral(NoSpan))),
            body.span
          )
        )
        query.copyMetadataFrom(q)
        query

  /** The model's own query, without the validity columns that [[withValidity]] added */
  def sourceOf(r: Relation): Relation =
    r match
      case Validity(source) =>
        source
      case q: Query =>
        sourceOf(q.body)
      case other =>
        other

  private object Validity:
    def unapply(r: Relation): Option[Relation] =
      r match
        case AddColumnsToRelation(
              source,
              List(SingleColumn(from, _, NoSpan), SingleColumn(to, _, NoSpan)),
              _
            ) if from.fullName == ValidFrom && to.fullName == ValidTo =>
          Some(source)
        case _ =>
          None

  /**
    * Fails at compile time when the typed model `m` can't be a snapshot. `ctx` is the context that
    * defines it
    */
  def check(m: ModelDef, config: SnapshotConfig)(using ctx: Context): Unit =
    def invalid(msg: String) = StatusCode
      .INVALID_MODEL_CONFIG
      .newException(s"model ${m.name.name}: ${msg}", ctx.sourceLocationAt(m.span))
    // Not ModelKeys.keyOf, which completes the model's symbol while this types the model
    val key = ModelKeys.declaredColumns(m).filter(_.primaryKey).map(_.columnName.leafName)
    if key.isEmpty then
      throw invalid(
        "a snapshot needs a key to follow each row. Extend a declaration with a primary key " +
          s"column: type ${m.name.name}_key = { id: int primary key }, and model ${m
              .name
              .name} extends ${m.name.name}_key with { ... }"
      )
    if m.givenRelationType.nonEmpty then
      throw invalid(
        s"a snapshot adds ${ValidFrom} and ${ValidTo} to its columns, so it can't have a type. " +
          "Use extends"
      )
    val source = sourceOf(m.child).relationType
    if !source.hasUnknownColumns && source.fields.nonEmpty then
      checkColumns(m.name.name, source.fields.map(_.name.name), key, config).foreach(e =>
        throw invalid(e)
      )

  /** Why a query with these columns can't be the source of a snapshot */
  def checkColumns(
      model: String,
      columns: Seq[String],
      key: List[String],
      config: SnapshotConfig
  ): Option[String] =
    def has(c: String) = columns.exists(_.equalsIgnoreCase(c))
    if columns.exists(c => c == "*" || c.isEmpty) then
      None
    else
      List(ValidFrom, ValidTo)
        .find(has)
        .map(c => s"the query has a column ${c}, which a snapshot adds. Rename it")
        .orElse(
          (key ++ config.updatedAt ++ config.compare)
            .find(!has(_))
            .map(c => s"the query has no column ${c} (columns: ${columns.mkString(", ")})")
        )

end SnapshotModel

/**
  * The SQL that records a build in a snapshot's table. Each build writes, in one statement, the
  * versions it ends and the versions it starts, matched to the table by (key, `valid_from`), so
  * running it again finds nothing to write
  *
  * @param columns
  *   The columns of the model's query
  * @param key
  *   The model's key columns
  * @param quote
  *   Quotes a column name
  * @param at
  *   A date or timestamp expression as a UTC timestamp without time zone
  * @param now
  *   The time of the build, as such a timestamp
  * @param checksInSQL
  *   Whether the statement itself fails on rows that can't be recorded, with DuckDB's `error`
  */
case class SnapshotSQL(
    columns: List[String],
    key: List[String],
    config: SnapshotConfig,
    quote: String => String,
    at: String => String,
    now: String,
    checksInSQL: Boolean
):
  import SnapshotModel.*

  private val names: String       = columns.map(quote).mkString(", ")
  private val keys: List[String]  = key.map(k => quote(columnOf(k)))
  private def columnOf(n: String) = columns.find(_.equalsIgnoreCase(n)).getOrElse(n)
  private val startsAt: String    = config.updatedAt.map(c => at(quote(columnOf(c)))).getOrElse(now)
  private val allColumns          = columns.map(quote) ++ List(ValidFrom, ValidTo)
  private def on(a: String, b: String) = keys.map(k => s"${a}.${k} = ${b}.${k}").mkString(" and ")

  private def text(e: String) = s"coalesce(cast(${e} as varchar), 'NULL')"

  private val keyText = keys.map(text).mkString(" || ', ' || ")

  /** The versions of the first build: each source row as a current version */
  def firstVersions(source: String): String =
    s"""with __wv_source as (
       |${checkedRows(source)}
       |)
       |select ${names}, __wv_at as ${ValidFrom}, cast(null as timestamp) as ${ValidTo}
       |from __wv_source""".stripMargin

  /** The keys of `source` that can't be recorded, with the problem of each */
  def invalidRows(source: String): String =
    s"""select problem, key_text from (
       |  select ${problem} as problem, ${keyText} as key_text
       |  from (select ${names}, ${startsAt} as __wv_at from ${source}) as r
       |) as p where problem is not null limit 1""".stripMargin

  // Why a source row can't be recorded, or NULL
  private def problem: String =
    s"case when ${keys.map(k => s"${k} is null").mkString(" or ")} then '${SnapshotSQL.NullKey}'" +
      s" when count(*) over (partition by ${keys.mkString(", ")}) > 1 then '${SnapshotSQL
          .RepeatedKey}'" + s" when __wv_at is null then '${SnapshotSQL.NoTime}' end"

  // The rows of `source` with the time their versions start at, `__wv_at`
  private def checkedRows(source: String): String =
    // Fails when the row is read, not when the statement is planned: the message depends on the key
    val time =
      if checksInSQL then
        s"case when __wv_problem is null then __wv_at else error('${SnapshotSQL.ErrorPrefix}' " +
          s"|| __wv_problem || ' (key: ' || ${keyText} || ')') end"
      else
        "__wv_at"
    s"""  select ${names}, ${time} as __wv_at
       |  from (
       |    select ${names}, __wv_at, ${problem} as __wv_problem
       |    from (select ${names}, ${startsAt} as __wv_at from ${source}) as r
       |  ) as p""".stripMargin

  /**
    * The versions this build ends and starts, given the rows of `source` and the versions in
    * `table`. The latest version of each key tells its state: current, or ended because its row
    * left the source. A version starts after the start of the one before it and not before its end,
    * so no two versions of a key have the same `valid_from`, whatever the clocks say
    */
  def changes(source: String, table: String): String =
    val differs =
      config.updatedAt match
        case Some(c) =>
          // Not valid_from, which is later than updated_at in a version that started after a delete
          s"s.__wv_at > ${at(s"l.${quote(columnOf(c))}")}"
        case None =>
          val compared =
            if config.compare.nonEmpty then
              config.compare.map(columnOf)
            else
              columns.filterNot(c => key.exists(_.equalsIgnoreCase(c)))
          // A key without other columns never changes
          if compared.isEmpty then
            "false"
          else
            compared.map(quote).map(c => s"s.${c} is distinct from l.${c}").mkString(" or ")
    val sameTypes =
      if checksInSQL then
        val cases = columns
          .map(quote)
          .map(c =>
            s"when typeof(s.${c}) <> typeof(l.${c}) then error('${SnapshotSQL.ErrorPrefix}column ${c
                .replace(
                  "'",
                  "''"
                )} is now ' || typeof(s.${c}) || ', but the history has ' || typeof(l.${c}) || '. Cast it in the model')"
          )
        s"\n  and case ${cases.mkString(" ")} else true end"
      else
        ""
    val changed = s"s.__wv_at is not null and l.${ValidTo} is null and (${differs})"
    val ended   =
      if config.closeDeleted then
        s"(${changed}) or s.__wv_at is null"
      else
        changed
    val start   = "case when s.__wv_at < l.__wv_next then l.__wv_next else s.__wv_at end"
    val deleted = s"case when ${now} < l.__wv_next then l.__wv_next else ${now} end"
    s"""with __wv_source as (
       |${checkedRows(source)}
       |),
       |__wv_latest as (
       |  select ${allColumns.mkString(", ")},
       |    case when ${ValidTo} is null then ${ValidFrom} + interval '0.000001' second else ${ValidTo} end as __wv_next
       |  from (
       |    select ${allColumns.mkString(", ")}, row_number() over (partition by ${keys.mkString(
        ", "
      )} order by ${ValidFrom} desc) as __wv_pos
       |    from ${table}
       |  ) as v where __wv_pos = 1
       |)
       |select
       |${columns
        .map(quote)
        .map(c => s"  case when side.ends = 1 then l.${c} else s.${c} end as ${c},")
        .mkString("\n")}
       |  case when side.ends = 1 then l.${ValidFrom} else ${start} end as ${ValidFrom},
       |  case when side.ends = 0 then cast(null as timestamp) when s.__wv_at is not null then ${start} else ${deleted} end as ${ValidTo}
       |from __wv_source as s
       |full join __wv_latest as l on ${on("s", "l")}
       |cross join (values (0), (1)) as side(ends)
       |where (
       |  side.ends = 1 and l.${ValidFrom} is not null and l.${ValidTo} is null and (${ended})
       |  or side.ends = 0 and s.__wv_at is not null
       |    and (l.${ValidFrom} is null or l.${ValidTo} is not null or (${changed}))
       |)${sameTypes}""".stripMargin

  end changes

  /** Applies [[changes]] to the table in one MERGE */
  def merge(source: String, table: String): String =
    s"""merge into ${table} as t using (
       |${changes(source, table)}
       |) as n on ${on("t", "n")} and t.${ValidFrom} = n.${ValidFrom}
       |when matched then update set ${ValidTo} = n.${ValidTo}
       |when not matched then insert (${allColumns.mkString(", ")}) values (${allColumns
        .map(c => s"n.${c}")
        .mkString(", ")})""".stripMargin

end SnapshotSQL

object SnapshotSQL:
  val ErrorPrefix: String = "snapshot: "
  val NullKey: String     = "a row has no value in a key column"
  val RepeatedKey: String = "more than one row has the same key"
  val NoTime: String      = "the updated_at column of a row is NULL"

  def duckdb(columns: List[String], key: List[String], config: SnapshotConfig): SnapshotSQL =
    // epoch_us is the same UTC time for a timestamp with or without time zone, whatever the
    // session's time zone
    def at(e: String) = s"make_timestamp(epoch_us(${e}))"
    SnapshotSQL(columns, key, config, KeyFilterSQL.quoted, at, at("now()"), checksInSQL = true)

  /** For the wvlet engine, whose session checks the rows. `now` is the time of the build */
  def engine(
      columns: List[String],
      key: List[String],
      config: SnapshotConfig,
      now: String
  ): SnapshotSQL = SnapshotSQL(
    columns,
    key,
    config,
    KeyFilterSQL.quoted,
    e => s"cast(${e} as timestamp)",
    now,
    checksInSQL = false
  )

  /** Why rows with `columns` can't be added to `table`, which has columns `stored` */
  def columnMismatch(table: String, columns: Seq[String], stored: Seq[String]): Option[String] =
    import SnapshotModel.*
    def missing(from: Seq[String], in: Seq[String]) = from.filterNot(c =>
      in.exists(_.equalsIgnoreCase(c))
    )
    if missing(List(ValidFrom, ValidTo), stored).nonEmpty then
      Some(
        s"table ${table} exists and isn't a snapshot: it has no ${ValidFrom} and ${ValidTo} " +
          s"(columns: ${stored.mkString(", ")}). " + "Set another alias, or drop the table"
      )
    else
      val added   = missing(columns, stored)
      val removed = missing(stored, columns ++ List(ValidFrom, ValidTo))
      Option.when(added.nonEmpty || removed.nonEmpty)(
        List(
          Option.when(added.nonEmpty)(
            s"the history in ${table} has no column ${added.mkString(", ")}"
          ),
          Option.when(removed.nonEmpty)(
            s"the query no longer has column ${removed.mkString(", ")} of the history in ${table}"
          )
        ).flatten.mkString(", and ") +
          ". Select the same columns, or change the table with alter table"
      )

end SnapshotSQL
