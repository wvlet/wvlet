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
package wvlet.lang.compiler.analyzer

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.ContextUtil.*
import wvlet.lang.compiler.TypeClassMapping
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.DotRef
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.FunctionApply
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.plan.*

/**
  * Built-in type classes over rows, `trait edge[A] = { def edge_src: A; def edge_dst: A }` and
  * `trait interval[A] = { def interval_start: A; def interval_end: A }`. An `extend X as edge[A]`
  * statement maps rows to one, and an operator called with no arguments, such as
  * `connected_components` or `reachable`, takes its columns from the mapping of its input rows:
  * from the nearest `cast as X`, or from a table named X.
  */
object TypeClasses:

  /**
    * A type class with one type parameter A
    *
    * @param members
    *   The defs of type A every mapping gives, in the order an operator takes them
    * @param orderable
    *   Whether A must be a type with an order (numbers, dates, timestamps, strings)
    */
  case class TypeClass(name: String, members: List[String], orderable: Boolean):
    def signature: String =
      s"trait ${name}[A] = { ${members.map(m => s"def ${m}: A").mkString("; ")} }"

  val edge     = TypeClass("edge", List("edge_src", "edge_dst"), orderable = false)
  val interval = TypeClass("interval", List("interval_start", "interval_end"), orderable = true)

  private val all: Map[String, TypeClass] = List(edge, interval).map(t => t.name -> t).toMap

  def find(name: String): Option[TypeClass] = all.get(name)

  /** The type class whose members an operator called with no arguments takes */
  def ofOperator(name: String): Option[TypeClass] =
    name match
      case ConnectedComponents.name | Reachable.name =>
        Some(edge)
      case n if BuiltinPartialQueries.names.contains(n) =>
        // Every built-in partial query takes (interval_start, interval_end)
        Some(interval)
      case _ =>
        None

  /** The named arguments, other than its columns, that an operator taking a mapping accepts */
  def optionsOf(name: String): Set[String] =
    name match
      case Reachable.name =>
        Set(Reachable.maxDepthArg)
      case _ =>
        Set.empty

  /** Check an `extend` statement's shape and record it for later lookups */
  def register(e: ExtendDef)(using ctx: Context): Unit =
    def error(msg: String, span: wvlet.lang.api.Span = e.span) = StatusCode
      .SYNTAX_ERROR
      .newException(msg, ctx.sourceLocationAt(span))
    val tc = find(e.traitName.leafName).getOrElse {
      throw error(
        s"Unknown type class '${e.traitName.fullName}'. Known type classes: ${all
            .values
            .map(_.signature)
            .mkString(", ")}"
      )
    }
    val defined = e.defs.map(_.name.name)
    defined
      .diff(defined.distinct)
      .headOption
      .foreach(d => throw error(s"${d} is defined more than once"))
    defined
      .find(d => !tc.members.contains(d))
      .foreach { d =>
        throw error(
          s"${tc.name} has no member ${d}: ${tc.signature}",
          e.defs.find(_.name.name == d).get.span
        )
      }
    tc.members
      .find(m => !defined.contains(m))
      .foreach { m =>
        throw error(s"extend ${e.name.fullName} as ${tc.name} needs def ${m}: ${tc.signature}")
      }
    e.defs
      .find(f => f.args.nonEmpty || f.expr.isEmpty)
      .foreach { f =>
        throw error(
          s"def ${f.name.name} takes no arguments and needs a body: def ${f.name.name} = <column>",
          f.span
        )
      }
    if tc.orderable && !isOrderable(e.typeArg) then
      throw error(
        s"${tc.name}[A] needs a type with an order, such as long, date, or timestamp, not ${e
            .typeArg
            .typeDescription}"
      )
    ctx.global.typeClassMappings((key(e.name), tc.name)) = TypeClassMapping(e, ctx.compilationUnit)

  end register

  /** Drop the mappings of a previous compilation of this unit, e.g., after an edit */
  def forget(unit: CompilationUnit)(using ctx: Context): Unit = ctx
    .global
    .typeClassMappings
    .filterInPlace((_, m) => m.unit ne unit)

  private def key(name: NameExpr): String = name.fullName.toLowerCase

  /** The mappings declared with the given name, for any type class */
  def mappingsNamed(name: NameExpr)(using ctx: Context): List[TypeClassMapping] =
    val k = key(name)
    ctx
      .global
      .typeClassMappings
      .collect {
        case ((n, _), m) if n == k =>
          m
      }
      .toList

  /**
    * The mapping of type class tc for the rows of input: the nearest `cast as X` below operators
    * that keep the rows (where, order by, limit, ...), or else the table or model the rows come
    * from. None when the rows have none, or a cast gives rows another mapping.
    */
  def mappingOf(input: Relation, tc: TypeClass)(using ctx: Context): Option[TypeClassMapping] =
    // `extend jobs` and `extend s.jobs` both match the table s.jobs
    def byName(nameParts: List[String]): Option[TypeClassMapping] =
      val parts = nameParts.map(_.toLowerCase)
      // The most qualified match wins: extend s.jobs over extend jobs
      ctx
        .global
        .typeClassMappings
        .collect {
          case ((n, t), m) if t == tc.name && parts.endsWith(n.split("\\.").toList) =>
            n.split("\\.").length -> m
        }
        .maxByOption(_._1)
        .map(_._2)

    def loop(r: Relation): Option[TypeClassMapping] =
      r match
        case c: CastAs =>
          ctx.global.typeClassMappings.get((key(c.target), tc.name))
        case _: Distinct =>
          None
        case f: FilteringRelation =>
          loop(f.child)
        case b: BracedRelation =>
          loop(b.child)
        case a: AliasedRelation =>
          // A named value, e.g., val jobs(...) = [...], or the table below an alias
          byName(List(a.alias.leafName)).orElse(loop(a.child))
        case t: TableScan =>
          byName(t.name.qName)
        case m: ModelScan =>
          byName(m.name.qName)
        case v: Values if v.schema.typeName.name.nonEmpty =>
          // A table value, val jobs(...) = [...], is named by its schema
          byName(List(v.schema.typeName.name))
        case t: TableRef =>
          byName(t.name.fullName.split("\\.").toList)
        case _ =>
          None
    loop(input)

  end mappingOf

  /**
    * Check a mapping against the columns of the rows it is given: each def must use only input
    * columns and have type A. `typeExpr` types an expression in place against the input. Errors
    * point at the `extend` statement.
    */
  def check(m: TypeClassMapping, input: wvlet.lang.model.RelationType, at: String)(
      typeExpr: Expression => Unit
  )(using ctx: Context): Unit =
    val e                                   = m.definition
    def location(span: wvlet.lang.api.Span) = m.unit.sourceLocationAt(span)
    if input.isResolved then
      val columns = input.fields.map(_.name.name.toLowerCase).toSet
      e.defs
        .foreach { f =>
          val body = f.expr.get
          // Column references, not function names or struct fields
          val names                        = List.newBuilder[String]
          def collect(x: Expression): Unit =
            x match
              case i: Identifier =>
                names += i.leafName
              case d: DotRef =>
                collect(d.qualifier)
              case fa: FunctionApply =>
                fa.args.foreach(a => collect(a.value))
              case other =>
                other.children.foreach(collect)
          collect(body)
          names
            .result()
            .find(n => n != "_" && !columns.contains(n.toLowerCase))
            .foreach { n =>
              throw StatusCode
                .COLUMN_NOT_FOUND
                .newException(
                  s"${e.name.fullName}.${f.name.name} uses column ${n}, which the rows of ${at} " +
                    s"do not have. Columns: ${input.fields.map(_.name.name).mkString(", ")}",
                  location(f.span)
                )
            }
          typeExpr(body)
          if body.dataType.isResolved && !sameKind(body.dataType, e.typeArg) then
            throw StatusCode
              .TYPE_ERROR
              .newException(
                s"${e.name.fullName}.${f.name.name} has type ${body.dataType.typeDescription}, " +
                  s"but extend ${e.name.fullName} as ${e.traitName.fullName}[${e
                      .typeArg
                      .typeDescription}] needs ${e.typeArg.typeDescription}",
                location(f.span)
              )
        }
    end if

  end check

  private def kind(t: DataType): String =
    t match
      case DataType.ByteType | DataType.ShortType | DataType.IntType | DataType.LongType =>
        "integer"
      case _: DataType.FractionType =>
        "fraction"
      case _: DataType.DecimalType =>
        "decimal"
      case DataType.StringType | _: DataType.VarcharType | _: DataType.CharType =>
        "string"
      case ts: DataType.TimestampType =>
        ts.field.toString.toLowerCase
      case other =>
        other.baseTypeName.name.toLowerCase

  /** Integer widths and string types count as one type, as do timestamps with or without zones */
  private def sameKind(actual: DataType, expected: DataType): Boolean =
    expected == DataType.AnyType || kind(actual) == kind(expected)

  private def isOrderable(t: DataType): Boolean =
    t match
      case _: DataType.NumericType | _: DataType.DecimalType | _: DataType.TimestampType | DataType
            .DateType =>
        true
      case _ =>
        kind(t) == "string"

end TypeClasses
