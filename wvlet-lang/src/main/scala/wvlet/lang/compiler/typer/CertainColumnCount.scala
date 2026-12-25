package wvlet.lang.compiler.typer

import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * The number of columns that a query returns on every engine, or None unless its plan proves it. A
  * relation type isn't enough: it has one field for `*`, for `unnest(...)` of a struct, and for
  * `sql"a, b"`, and the catalog of a table may be out of date
  */
private[typer] object CertainColumnCount:

  def of(r: LogicalPlan): Option[Int] =
    r match
      case v: Values =>
        v.rows
          .map {
            case row: ArrayConstructor =>
              Some(row.values.size)
            case _ =>
              None
          }
          .distinct match
          case List(n) =>
            n
          case _ =>
            None
      case f: FileScan if f.columns.isEmpty || f.columns.size == f.schema.fields.size =>
        f.schema match
          case s: DataType.SchemaType if s.parent.isEmpty && s.fields.nonEmpty =>
            Some(s.fields.size)
          case _ =>
            None
      case a: AliasedRelation =>
        of(a.child).filter(n => a.columnNames.forall(_.size <= n))
      case b: BracedRelation =>
        of(b.child)
      case f: FilteringRelation =>
        of(f.child)
      case p: Project =>
        sum(
          p.selectItems
            .map {
              case a: AllColumns if a.nameExpr.fullName == "*" =>
                of(p.child)
              case SingleColumn(_, _: Wildcard, _) =>
                of(p.child)
              case item =>
                oneColumn(item)
            }
        )
      case a: Agg if !hasPivot(a.child) =>
        sum((a.keys ++ a.aggExprs).map(oneColumn))
      case s: SetOperation =>
        s.children.map(of).distinct match
          case List(n) =>
            n
          case _ =>
            None
      case _ =>
        None

  private def sum(counts: List[Option[Int]]): Option[Int] =
    Option.when(counts.nonEmpty && counts.forall(_.isDefined))(counts.flatten.sum)

  private def hasPivot(r: Relation): Boolean =
    var found = false
    r.traverse { case _: Pivot =>
      found = true
    }
    found

  private def oneColumn(item: Attribute): Option[Int] =
    item match
      case s: SingleColumn if !isMany(s.expr) =>
        Some(1)
      case g: UnresolvedGroupingKey if !isMany(g.child) =>
        Some(1)
      case _ =>
        None

  /**
    * Whether the item may stand for several columns: `s.*`, raw SQL, `columns(...)`, `unnest(...)`
    */
  private def isMany(e: Expression): Boolean =
    e match
      case _: Wildcard =>
        true
      // A def with a sql"..." body has a declared type, and written in a query it has none
      case i: InterpolatedString if !i.dataType.isResolved && !hasType(i) =>
        true
      case d: DotRef if d.name.leafName == "*" =>
        true
      case _ =>
        (e :: e.collectSubExpressions).exists {
          case f: FunctionApply =>
            f.base match
              case n: NameExpr =>
                expanding(n.leafName.toLowerCase)
              case _ =>
                false
          case s: StringPart =>
            expanding.exists(name => s.value.toLowerCase.contains(s"${name}("))
          case _ =>
            false
        }

  private def hasType(e: Expression): Boolean =
    e.tpe match
      case t: DataType =>
        t.isResolved
      case _ =>
        false

  private val expanding = Set("columns", "unnest", "explode", "flatten")

end CertainColumnCount
