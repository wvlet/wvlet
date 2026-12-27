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
package wvlet.lang.compiler.transform

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * The query an engine runs for a merge (`append to t on keys when ...`): the table rows joined
  * with the incoming rows on the keys, one row per pair a clause applies to, holding the clause's
  * index ([[ClauseColumn]]), the table row's identity ([[identityColumn]], NULL for an inserted
  * row), and the row the clause writes ([[valueColumn]] per table column, NULL for a delete)
  */
object MergePlan:
  val ClauseColumn: String           = "__wv_merge_clause"
  val SourceAlias: String            = "new"
  private val TargetMark: String     = "__wv_merge_t"
  private val SourceMark: String     = "__wv_merge_n"
  def identityColumn(i: Int): String = s"__wv_merge_id${i}"
  def valueColumn(i: Int): String    = s"__wv_merge_v${i}"

  /**
    * @param target
    *   the table rows, with the columns `targetColumns` and `identity`
    * @param alias
    *   the name clauses use for the table row
    * @param identity
    *   the columns of `target` that identify a table row (a row position, or the key)
    */
  def relation(
      target: Relation,
      alias: String,
      source: Relation,
      keys: Seq[String],
      clauses: Seq[MergeClause],
      targetColumns: Seq[String],
      sourceColumns: Seq[String],
      identity: Seq[String]
  ): Relation =
    checkAssignments(alias, clauses, targetColumns)
    def name(s: String): Identifier           = UnquotedIdentifier(s, NoSpan)
    def ref(q: String, c: String): Expression = DotRef(
      name(q),
      name(c),
      DataType.UnknownType,
      NoSpan
    )
    def col(n: String, e: Expression): SingleColumn = SingleColumn(name(n), e, NoSpan)
    def mark(r: Relation, m: String, as: String)    = AliasedRelation(
      AddColumnsToRelation(r, List(col(m, TrueLiteral(NoSpan))), NoSpan),
      name(as),
      None,
      NoSpan
    )
    def long(i: Int): Expression = LongLiteral(i.toLong, i.toString, NoSpan)
    val kinds                    = clauses.map(_.kind).toSet
    val joinType                 =
      if kinds.contains(MergeKind.Missing) then
        JoinType.FullOuterJoin
      else if kinds.contains(MergeKind.Unmatched) then
        JoinType.RightOuterJoin
      else
        JoinType.InnerJoin
    val on = keys
      .map(k => Eq(ref(alias, k), ref(SourceAlias, k), NoSpan): Expression)
      .reduce((a, b) => And(a, b, NoSpan))
    val joined = Join(
      joinType,
      mark(target, TargetMark, alias),
      mark(source, SourceMark, SourceAlias),
      JoinOn(on, NoSpan),
      asof = false,
      NoSpan
    )
    val hasTarget = IsNotNull(ref(alias, TargetMark), NoSpan)
    val hasSource = IsNotNull(ref(SourceAlias, SourceMark), NoSpan)
    val whens     =
      clauses
        .zipWithIndex
        .map { (c, i) =>
          val kind =
            c.kind match
              case MergeKind.Matched =>
                And(hasTarget, hasSource, NoSpan)
              case MergeKind.Unmatched =>
                IsNull(ref(alias, TargetMark), NoSpan)
              case MergeKind.Missing =>
                IsNull(ref(SourceAlias, SourceMark), NoSpan)
          WhenClause(c.condition.fold(kind)(And(kind, _, NoSpan)), long(i), NoSpan)
        }
        .toList
    val clauseRef  = name(ClauseColumn)
    val withClause = AddColumnsToRelation(
      joined,
      List(col(ClauseColumn, CaseExpr(None, whens, Some(long(-1)), NoSpan))),
      NoSpan
    )
    val applied = Filter(withClause, GreaterThanOrEq(clauseRef, long(0), NoSpan), NoSpan)
    val values  = targetColumns
      .zipWithIndex
      .map { (c, j) =>
        val writes =
          clauses
            .zipWithIndex
            .flatMap { (clause, i) =>
              valueOf(clause, c, sourceColumns).map(v =>
                WhenClause(
                  Eq(clauseRef, long(i), NoSpan),
                  v.getOrElse(
                    ref(
                      if clause.kind == MergeKind.Unmatched then
                        SourceAlias
                      else
                        alias
                      ,
                      c
                    )
                  ),
                  NoSpan
                )
              )
            }
            .toList
        col(valueColumn(j), CaseExpr(None, writes, None, NoSpan))
      }
    val items =
      col(ClauseColumn, clauseRef) ::
        identity.zipWithIndex.map((c, i) => col(identityColumn(i), ref(alias, c))).toList :::
        values.filter(_.expr.asInstanceOf[CaseExpr].whenClauses.nonEmpty).toList
    Project(applied, items, NoSpan)

  end relation

  /**
    * The value `clause` writes to table column `column`: None for a delete or an inserted column
    * the clause leaves to its default, Some(None) for the column's own value (the table row's, or
    * the incoming row's of the same name), Some(Some(e)) for an assigned expression
    */
  private def valueOf(
      clause: MergeClause,
      column: String,
      sourceColumns: Seq[String]
  ): Option[Option[Expression]] =
    def assigned(a: List[UpdateAssignment]) = a
      .find(_.target.leafName.equalsIgnoreCase(column))
      .map(_.expr)
    clause.action match
      case MergeAction.Delete =>
        None
      case MergeAction.Update(a) =>
        Some(assigned(a))
      case MergeAction.Insert(Nil) =>
        Option.when(sourceColumns.exists(_.equalsIgnoreCase(column)))(None)
      case MergeAction.Insert(a) =>
        assigned(a).map(Some(_))

  /** Fails on an update or insert of a column table `table` lacks, or of one column twice */
  def checkAssignments(table: String, clauses: Seq[MergeClause], targetColumns: Seq[String]): Unit =
    clauses
      .flatMap(_.action.assignments)
      .foreach { a =>
        if !targetColumns.exists(_.equalsIgnoreCase(a.target.leafName)) then
          throw StatusCode
            .COLUMN_NOT_FOUND
            .newException(s"Column ${a.target.leafName} is not found in ${table}")
      }
    clauses.foreach { c =>
      c.action
        .assignments
        .groupBy(_.target.leafName.toLowerCase)
        .collectFirst {
          case (n, as) if as.size > 1 =>
            n
        }
        .foreach { n =>
          throw StatusCode
            .SYNTAX_ERROR
            .newException(s"Column ${n} is assigned twice in a when ${c.kind.keyword} clause")
        }
    }

  /** Whether `clause` writes table column `column`, so an inserted row doesn't take its default */
  def writes(clause: MergeClause, column: String, sourceColumns: Seq[String]): Boolean =
    valueOf(clause, column, sourceColumns).isDefined

end MergePlan
