package wvlet.lang.compiler.query

import wvlet.lang.api.LinePosition
import wvlet.lang.api.Span
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.plan.*

object QuerySelector:

  /** Whether running a statement does something by itself, unlike a definition */
  def isRunnable(stmt: LogicalPlan): Boolean =
    stmt match
      case _: ForLoop | _: TransactionBlock =>
        true
      case _: LanguageStatement =>
        false
      case _: TopLevelStatement =>
        true
      case _ =>
        false

  /**
    * The statements of a parsed unit that an editor offers to run, in source order, each with the
    * range of its text. The statement's own span can be shorter: that of a save starts at `save`
    *
    * @param plan
    *   the unresolved plan, since a resolved one can hold spans of other files
    */
  def runnableStatements(plan: LogicalPlan): List[(LogicalPlan, Span)] = statements(plan).filter(
    (s, _) => isRunnable(s)
  )

  /** Like [[runnableStatements]], with the definitions */
  def statements(plan: LogicalPlan): List[(LogicalPlan, Span)] =
    plan match
      case p: PackageDef =>
        p.statements
          .filter(_.span.exists)
          .map { s =>
            var range = s.span
            s.traverse {
              case child if child.span.exists =>
                range = Span.within(
                  range.start.min(child.span.start),
                  range.end.max(child.span.end)
                )
            }
            s -> range
          }
      case other =>
        Nil

  /**
    * The statement at an offset. In a comment or a blank line, it is the one that starts right
    * below, or else the one above. Only the statements that start at the offset `from` or later
    * count
    */
  def statementNear(unit: CompilationUnit, cursor: Int, from: Int = 0): Option[LogicalPlan] =
    val offset = cursor.max(0).min(unit.sourceFile.length)
    val all    = statements(unit.unresolvedPlan).filter(_._2.start >= from)
    all
      .find(_._2.containsInclusive(offset))
      .orElse {
        val text                      = unit.sourceFile.getContentAsString
        def lines(from: Int, to: Int) = text.substring(from, to).split("\n", -1).toSeq
        val above                     = all.findLast(_._2.end < offset)
        val below                     = all.find(_._2.start > offset)
        val isInLineOfAbove           = above.exists((_, r) => lines(r.end, offset).size == 1)
        val isRightAbove              = below.exists((_, r) =>
          // The first and the last part belong to the lines of the cursor and the statement
          lines(offset, r.start).drop(1).dropRight(1).forall(_.trim.nonEmpty)
        )
        if isRightAbove && !isInLineOfAbove then
          below
        else
          above.orElse(below)
      }
      .map(_._1)

  /** The smallest query in `plan` that contains the offset */
  private def subQueryAt(plan: LogicalPlan, offset: Int): Option[Relation] =
    var subQuery: Option[Relation] = None
    plan.traverse {
      case r: Relation
          if r.span.containsInclusive(offset) &&
            (subQuery.isEmpty || subQuery.exists(x => r.span.size < x.span.size)) =>
        subQuery = Some(r)
    }
    subQuery

  /**
    * The part of a statement that [[statementNear]] found for an offset: the innermost query there,
    * or the statement's whole query from outside of it, such as from a comment. The statement
    * itself when it has no query
    */
  def selectPart(statement: LogicalPlan, offset: Int, selection: QuerySelection): LogicalPlan =
    // A save is a relation as well, but not one that can be read
    val source =
      statement match
        case s: Save =>
          s.child
        case other =>
          other
    def query: Option[Relation] = subQueryAt(source, offset).orElse {
      var whole: Option[Relation] = None
      source.traverse {
        case r: Relation if whole.isEmpty =>
          whole = Some(r)
      }
      whole
    }
    selection match
      case QuerySelection.Subquery =>
        query.map(r => Query(r, statement.span.extendTo(r.span))).getOrElse(statement)
      case QuerySelection.Describe =>
        query.map(r => Describe(r, statement.span.extendTo(r.span))).getOrElse(statement)
      case _ =>
        statement

  def selectQuery(
      unit: CompilationUnit,
      linePosition: LinePosition,
      selection: QuerySelection
  ): LogicalPlan =
    val targetOffset =
      if linePosition.isEmpty then
        unit.sourceFile.length - 1
      else
        val offset = unit.sourceFile.offsetAt(linePosition)
        selection match
          case QuerySelection.Single =>
            statementNear(unit, offset).map(_.span.end).getOrElse(offset)
          case QuerySelection.AllBefore =>
            // The span of a save starts at its own keyword, after its query
            statements(unit.unresolvedPlan)
              .find(_._2.containsInclusive(offset))
              .map(_._1.span.end)
              .getOrElse(offset)
          case _ =>
            offset

    selectQuery(unit.resolvedPlan, targetOffset, selection)

  def selectQuery(
      inputPlan: LogicalPlan,
      targetOffset: Int,
      selection: QuerySelection
  ): LogicalPlan =

    def findTargetStatement(plan: LogicalPlan): Option[TopLevelStatement] = plan
      .children
      .collectFirst {
        // Find the top-level statement that contains the target offset
        case l: TopLevelStatement if l.span.containsInclusive(targetOffset) =>
          l
      }

    selection match
      case QuerySelection.Single =>
        findTargetStatement(inputPlan).getOrElse(inputPlan)
      case QuerySelection.Subquery =>
        findTargetStatement(inputPlan)
          .flatMap { stmt =>
            subQueryAt(stmt, targetOffset).map { r =>
              Query(r, stmt.span.extendTo(r.span))
            }
          }
          .getOrElse(inputPlan)
      case QuerySelection.Describe =>
        findTargetStatement(inputPlan)
          .flatMap { stmt =>
            subQueryAt(stmt, targetOffset).map { r =>
              Describe(r, stmt.span.extendTo(r.span))
            }
          }
          .getOrElse(inputPlan)
      case QuerySelection.AllBefore =>
        inputPlan.match
          case p: PackageDef =>
            p.copy(statements =
              p.statements
                .filter(t => t.span.end <= targetOffset || t.span.containsInclusive(targetOffset))
            )
          case _ =>
            inputPlan
      case QuerySelection.All =>
        inputPlan
    end match

  end selectQuery

end QuerySelector
