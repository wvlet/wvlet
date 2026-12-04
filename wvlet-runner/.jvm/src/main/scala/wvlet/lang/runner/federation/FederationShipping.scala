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
package wvlet.lang.runner.federation

import wvlet.lang.api.Span
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.IntConstant
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.InterpolatedString
import wvlet.lang.model.expr.JoinOn
import wvlet.lang.model.expr.StringPart
import wvlet.lang.model.expr.UnquotedIdentifier
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.Join
import wvlet.lang.model.plan.JoinType
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TableInput

import java.nio.charset.StandardCharsets
import java.util.IdentityHashMap

/**
  * Rows inlined into a remote part's SQL: `sql` is a parenthesized `VALUES` list (or a typed empty
  * relation) whose columns are named by the alias around it
  */
case class InlineRows(sql: String, schema: RelationType, rows: Int, span: Span) extends TableInput:
  override def sqlExpr: Expression = InterpolatedString(
    UnquotedIdentifier("sql", span),
    List(StringPart(sql, span)),
    DataType.UnknownType,
    false,
    span
  )

  override val relationType: RelationType = schema
  override def toString: String           = s"InlineRows(${rows} rows)"

  /** The bytes of SQL text the rows add to a query */
  def bytes: Int = sql.getBytes(StandardCharsets.UTF_8).length

/**
  * Small-side shipping (toggle `federation_ship_small_side`), as
  * `formal/WvletFormal/Federation/Ship.lean` states it: bottom-up, a join whose one input runs on a
  * SQL connector's site and whose other input runs whole on another site gets that other input
  * evaluated first and inlined into the remote part as typed `VALUES`. The join, and the nodes
  * above it that the connector runs, then run in its part.
  *
  * The right input ships into the left input's site first, then the left input of an inner join
  * into the right input's site. The preserved input of a LEFT join never ships.
  */
object FederationShipping:

  /** The rows an inlined input may have, unless the connector sets `shipMaxRows` */
  val DefaultMaxRows: Int = 1000

  /** The SQL text an inlined input may add to a query, unless the connector sets `shipMaxBytes` */
  val DefaultMaxBytes: Int = 256 * 1024

  /**
    * How a statement's inputs ship
    *
    * @param mayShip
    *   whether every row of an input may leave its site (the data boundary)
    * @param inline
    *   the input's rows inlined for a site, or None when they don't fit the site's limits
    */
  case class Shipper(mayShip: Relation => Boolean, inline: (String, Relation) => Option[InlineRows])

  /** One input shipped into a part */
  case class Shipment(site: String, input: Relation, rows: InlineRows)

  /** A plan after shipping: the plan, the split rules that place its inlined rows, and shipments */
  case class Shipped(plan: LogicalPlan, sites: FederationSplit.Sites, shipments: List[Shipment])

  /** The join kinds whose right input may ship into the left input's site */
  private def shipsRight(t: JoinType): Boolean =
    t == JoinType.InnerJoin || t == JoinType.LeftOuterJoin

  /** The join kinds whose left input may ship into the right input's site */
  private def shipsLeft(t: JoinType): Boolean = t == JoinType.InnerJoin

  /** Inline the inputs that ship, bottom-up */
  def ship(plan: LogicalPlan, sites: FederationSplit.Sites, shipper: Shipper): Shipped =
    val inlined   = IdentityHashMap[LogicalPlan, String]()
    val rules     = sites.copy(leafSite = r => Option(inlined.get(r)).getOrElse(sites.leafSite(r)))
    val shipments = List.newBuilder[Shipment]

    def siteOf(p: LogicalPlan): Option[String] =
      FederationSplit.label(p, rules) match
        case FederationSplit.Label.Site(s) =>
          Some(s)
        case FederationSplit.Label.Mixed =>
          None

    def aliased(rows: InlineRows, qualifier: String, fields: List[NamedType]): Relation =
      AliasedRelation(
        rows,
        UnquotedIdentifier(qualifier, rows.span),
        Some(columnNames(fields)),
        rows.span
      )

    def into(j: Join, site: String, small: Relation, replace: Relation => Join): Option[Join] =
      val fields = small.relationType.fields.toList
      val names  = fields.map(_.name.name)
      FederationPushdown.sources(small) match
        case Some(List((qualifier, _)))
            if siteOf(small).exists(_ != site) && names.nonEmpty &&
              names.forall(FederationSplit.plainName) && names.distinct.size == names.size &&
              !hasInlineRows(small) && shipper.mayShip(small) =>
          val probe = InlineRows("", small.relationType, 0, small.span)
          val runs  =
            val p = aliased(probe, qualifier, fields)
            inlined.put(probe, site)
            try siteOf(replace(p)).contains(site)
            finally inlined.remove(probe)
          if !runs then
            None
          else
            shipper
              .inline(site, small)
              .map { rows =>
                val r = aliased(rows, qualifier, fields)
                inlined.put(rows, site)
                shipments += Shipment(site, small, rows)
                replace(r)
              }
        case _ =>
          None

    def remoteSite(p: Relation): Option[String] = siteOf(p).filter(s =>
      s != FederationSplit.engine && !FederationSplit.hasPinned(p)
    )

    def shipJoin(j: Join): Join =
      if j.asof || !j.cond.isInstanceOf[JoinOn] then
        j
      else
        val right =
          if shipsRight(j.joinType) then
            remoteSite(j.left).flatMap(s => into(j, s, j.right, r => j.copy(right = r)))
          else
            None
        right
          .orElse {
            if shipsLeft(j.joinType) then
              remoteSite(j.right).flatMap(s => into(j, s, j.left, l => j.copy(left = l)))
            else
              None
          }
          .getOrElse(j)

    val shipped = plan.transformUp { case j: Join =>
      shipJoin(j)
    }
    Shipped(shipped, rules, shipments.result())

  end ship

  // Evaluating an input reads its parts without this statement's shipments, so an input already
  // holding inlined rows can't ship again
  def hasInlineRows(p: LogicalPlan): Boolean =
    var found = false
    p.traverse { case _: InlineRows =>
      found = true
    }
    found

  /** Whether every column of `input` has a literal in a dialect */
  def shipsTypes(dbType: DBType, input: Relation): Boolean =
    val types = input.relationType.fields.map(_.dataType)
    types.nonEmpty && types.forall(t => sqlType(dbType, t).isDefined)

  /** The SQL type of a column for a dialect, or None for a type that doesn't ship */
  def sqlType(dbType: DBType, t: DataType): Option[String] =
    t match
      case DataType.BooleanType =>
        Some("boolean")
      case DataType.ByteType =>
        Some("tinyint")
      case DataType.ShortType =>
        Some("smallint")
      case DataType.IntType =>
        Some("integer")
      case DataType.LongType =>
        Some("bigint")
      case DataType.FloatType | DataType.RealType =>
        Some("real")
      case DataType.DoubleType =>
        Some("double")
      case DataType.DecimalType(IntConstant(p), IntConstant(s)) =>
        Some(s"decimal(${p}, ${s})")
      case DataType.StringType | _: DataType.VarcharType =>
        Some("varchar")
      case DataType.DateType =>
        Some("date")
      case DataType.TimestampType(DataType.TimestampField.TIMESTAMP, false, precision) =>
        // The engine keeps microseconds
        val p =
          precision match
            case Some(IntConstant(n)) =>
              n
            case _ =>
              6
        dbType match
          case DBType.DuckDB =>
            Some("timestamp")
          case DBType.Snowflake =>
            Some(s"timestamp_ntz(${p})")
          case _ =>
            Some(s"timestamp(${p})")
      case _ =>
        None

  /** A string literal escaped by the dialect's rules */
  def quote(dbType: DBType, s: String): String =
    val q = s.replace("'", "''")
    dbType match
      // Snowflake reads backslash escapes in single-quoted strings
      case DBType.Snowflake =>
        s"'${q.replace("\\", "\\\\")}'"
      case _ =>
        s"'${q}'"

  /**
    * A value as a literal of type `t` with the engine's meaning, or None when it can't be written
    * so. Values come as [[wvlet.lang.engine.EngineResult.toExternalRows]] gives them: integers as
    * Long, decimals, dates, and timestamps as text. `typed` adds a cast where the literal alone
    * would take another type; decimals and timestamps always carry one, as their literals' types
    * differ between dialects
    */
  def literal(dbType: DBType, t: DataType, v: Any, typed: Boolean): Option[String] = sqlType(
    dbType,
    t
  ).flatMap { tpe =>
    def cast(e: String)      = s"cast(${e} as ${tpe})"
    def maybeCast(e: String) =
      if typed then
        cast(e)
      else
        e
    if v == null then
      Some(maybeCast("null"))
    else
      t match
        case DataType.BooleanType =>
          v match
            case b: Boolean =>
              Some(maybeCast(b.toString))
            case _ =>
              None
        case DataType.ByteType | DataType.ShortType | DataType.IntType | DataType.LongType =>
          v match
            case n: (Long | Int | Short | Byte) =>
              Some(maybeCast(n.toString))
            case _ =>
              None
        case DataType.FloatType | DataType.RealType | DataType.DoubleType =>
          v match
            case n: (Double | Float) =>
              Some(cast(quote(dbType, n.toString)))
            case _ =>
              None
        case _: DataType.DecimalType =>
          v match
            case d: java.math.BigDecimal =>
              Some(cast(quote(dbType, d.toPlainString)))
            case s: String =>
              Some(cast(quote(dbType, s)))
            case _ =>
              None
        case DataType.DateType | _: DataType.TimestampType =>
          Some(cast(quote(dbType, v.toString)))
        case _ =>
          Some(maybeCast(quote(dbType, v.toString)))
    end if
  }

  /**
    * Rows as a parenthesized relation for a dialect: `(values (…), …)`, whose first row casts every
    * column, or a typed relation without rows. None when a column's type or a value can't be
    * written as a literal
    */
  def render(dbType: DBType, types: Seq[DataType], rows: Seq[IndexedSeq[Any]]): Option[String] =
    if rows.isEmpty then
      val nulls = types.map(t => sqlType(dbType, t).map(tpe => s"cast(null as ${tpe})"))
      Option.when(nulls.forall(_.isDefined))(
        s"(select ${nulls.flatten.mkString(", ")} where false)"
      )
    else
      val rendered = rows
        .zipWithIndex
        .map { (row, i) =>
          val values = types.indices.map(c => literal(dbType, types(c), row(c), typed = i == 0))
          Option.when(row.size == types.size && values.forall(_.isDefined))(
            values.flatten.mkString("(", ", ", ")")
          )
        }
      Option.when(rendered.forall(_.isDefined))(s"(values ${rendered.flatten.mkString(", ")})")

  /**
    * The column names of an alias over inlined rows. Their types stay unresolved, so that the alias
    * takes the rows' types
    */
  def columnNames(fields: Seq[NamedType]): List[NamedType] =
    fields.map(f => NamedType(f.name, DataType.UnknownType)).toList

  /** The schema of rows inlined for `input` */
  def schemaOf(input: Relation): RelationType = SchemaType(
    None,
    Name.typeName(s"_wv_inline"),
    input.relationType.fields.toList
  )

end FederationShipping
