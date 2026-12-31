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
package wvlet.lang.engine.plan

import wvlet.lang.engine.exec.*
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

import scala.collection.mutable

/**
  * A global aggregation with DISTINCT aggregates as two aggregations (`parallel_distinct_aggs`): an
  * inner one grouped by the DISTINCT arguments, which runs in parallel like any grouped
  * aggregation, and an outer one over its distinct rows. The DISTINCT calls must all take the same
  * arguments; each one with a FILTER reads a count of its FILTER's rows per distinct value, and the
  * other calls must split into partial aggregates ([[TwoPhaseAgg.supportsCalls]]), which the outer
  * aggregation combines
  */
private[plan] object DistinctAggSplit:

  /** The two aggregations: the inner one, and the outer one over a given (rewritten) inner one */
  case class Split(inner: HashAggOp, outer: Operator => Operator)

  def apply(a: HashAggOp, anyValue: Boolean, sharedPartials: Boolean): Option[Split] =
    val (distinct, plain) = a.aggs.partition(_.distinct)
    distinct.headOption.map(_.args) match
      case Some(args)
          if a.keys.isEmpty && args.nonEmpty &&
            distinct.forall(c => c.args == args && c.order.isEmpty) &&
            // The inner aggregation evaluates its keys to route a row, and again to group it
            !args.exists(RowFn.callsVolatile) && TwoPhaseAgg.supportsCalls(plain, anyValue) =>
        Some(split(a, args, sharedPartials))
      case _ =>
        None

  private def split(a: HashAggOp, args: Seq[VExpr], sharedPartials: Boolean): Split =
    val nk = args.size
    // A count of each DISTINCT call's FILTER rows per distinct value
    val flags                           = mutable.ArrayBuffer.empty[VExpr]
    val flagOf: IndexedSeq[Option[Int]] = a
      .aggs
      .map { c =>
        if !c.distinct then
          None
        else
          c.filter
            .map { f =>
              val i = flags.indexOf(f)
              if i >= 0 then
                i
              else
                flags += f
                flags.size - 1
            }
      }
    val flagAggs =
      flags.map(f => AggCall("count_if", Seq(f), false, None, PType.Int64)).toIndexedSeq
    val plainIdx           = a.aggs.indices.filterNot(i => a.aggs(i).distinct)
    val (partialAggs, rel) = TwoPhaseAgg.decompose(plainIdx.map(a.aggs), sharedPartials)
    val innerSchema        = Schema(
      args.toIndexedSeq.zipWithIndex.map((e, i) => Field(s"__distinct_${i}", e.ptype)) ++
        flagAggs.indices.map(i => Field(s"__filter_${i}", PType.Int64)) ++
        partialAggs.zipWithIndex.map((c, i) => Field(s"__partial_${i}", c.ptype))
    )
    val inner = options(
      a,
      HashAggOp(a.child, args.toIndexedSeq, flagAggs ++ partialAggs, innerSchema)
    )

    def col(i: Int): VExpr = ColRef(i, innerSchema(i).ptype, innerSchema(i).name)
    val distinctArgs       = (0 until nk).map(col)
    val partialBase        = nk + flagAggs.size
    // Outer aggregates: each DISTINCT call over the distinct values, then the merged partials
    val distinctCalls = a
      .aggs
      .indices
      .filter(i => a.aggs(i).distinct)
      .map { i =>
        val c = a.aggs(i)
        AggCall(
          c.name,
          distinctArgs,
          false,
          flagOf(i).map(f => Compare(CmpOp.Gt, col(nk + f), Const(0L, PType.Int64))),
          c.ptype
        )
      }
    val merged = partialAggs.zipWithIndex.map((c, j) => TwoPhaseAgg.merge(c, col(partialBase + j)))
    val outerAggs   = distinctCalls ++ merged
    val outerSchema = Schema(outerAggs.zipWithIndex.map((c, i) => Field(s"__final_${i}", c.ptype)))
    def ocol(i: Int): VExpr = ColRef(i, outerSchema(i).ptype, outerSchema(i).name)
    // The original aggregates in order: a DISTINCT call's own column, or its finished partials
    val outputs = mutable.ArrayBuffer.empty[VExpr]
    var d       = 0
    var p       = 0
    a.aggs
      .foreach { c =>
        if c.distinct then
          outputs += ocol(d)
          d += 1
        else
          val src = rel(p).map(j => ocol(distinctCalls.size + j))
          val v   = TwoPhaseAgg.finish(c, src)
          // A count over no distinct values merges no partials: 0, not NULL
          outputs += (
            if TwoPhaseAgg.isCount(c) then
              Coalesce(Seq(v, Const(0L, c.ptype)), c.ptype)
            else
              v
          )
          p += 1
      }
    Split(
      inner,
      in =>
        ProjectOp(
          options(a, HashAggOp(in, IndexedSeq.empty, outerAggs, outerSchema)),
          outputs.toIndexedSeq,
          a.schema
        )
    )

  end split

  /** `op` with the options the physical steps set on `a` before parallelizing */
  private def options(a: HashAggOp, op: HashAggOp): HashAggOp = op
    .withColumnMajorSums(a.columnMajorSums)
    .withDenseSelected(a.denseSelected)
    .withScratchBuffers(a.scratch != null)
    .withStringKeyBytes(a.stringKeyBytes)

end DistinctAggSplit
