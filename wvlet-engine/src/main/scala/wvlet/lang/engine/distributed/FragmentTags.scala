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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.expr.AndExpr
import wvlet.lang.engine.expr.ExprId
import wvlet.lang.engine.expr.OrExpr
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.vector.PType

/** Tags of the kinds of values a fragment holds, shared by its writer and reader */
private[distributed] object FragmentTags:
  // Plan nodes, in the order of RuntimePlan's cases
  final val Scan        = 0
  final val Values      = 1
  final val Filter      = 2
  final val Project     = 3
  final val Sort        = 4
  final val Limit       = 5
  final val Aggregate   = 6
  final val Join        = 7
  final val AsOfJoin    = 8
  final val InnerJoins  = 9
  final val Union       = 10
  final val SetOp       = 11
  final val Distinct    = 12
  final val Sample      = 13
  final val Components  = 14
  final val Window      = 15
  final val Unnest      = 16
  final val CTERef      = 17
  final val Reach       = 18
  final val Search      = 19
  final val Nearest     = 20
  final val LocalSource = 0
  final val Descriptor  = 1

  // Expressions
  final val ColRef             = 0
  final val Const              = 1
  final val CastExpr           = 2
  final val Arith              = 3
  final val Negate             = 4
  final val Compare            = 5
  final val NullSafeDistinct   = 6
  final val AndExpr            = 7
  final val OrExpr             = 8
  final val NotExpr            = 9
  final val IsNullExpr         = 10
  final val InList             = 11
  final val InExprs            = 12
  final val Materialized       = 13
  final val CaseWhen           = 14
  final val Coalesce           = 15
  final val LikeExpr           = 16
  final val RowFn              = 17
  final val FusedDecimalMul    = 18
  final val PerDictEntry       = 19
  final val PerSharedDictEntry = 20
  final val SharedRef          = 21
  final val LocalExpr          = 22
  final val InKeyBloom         = 23
  final val InKeyBloomRef      = 24
  final val BetweenExpr        = 25

  // Function references
  final val Scalar = 1
  final val Named  = 2

  // Registry parameters
  final val PNull     = 0
  final val PString   = 1
  final val PInt      = 2
  final val PLong     = 3
  final val PDouble   = 4
  final val PBool     = 5
  final val PTypeOf   = 6
  final val PInterval = 7
  final val PExpr     = 8
  final val PList     = 9
  final val PIndexed  = 10
  final val PValue    = 11

  // Parquet filters
  final val FCompare   = 0
  final val FIsNull    = 1
  final val FIsNotNull = 2
  final val FAnd       = 3
  final val FOr        = 4
  final val FLocal     = 5
  final val FOneOf     = 6
  final val FNot       = 7
  final val VValue     = 0
  final val VDate      = 1
  final val VInstant   = 2

  // Types
  final val TDecimal = 100
  final val TList    = 101
  final val TStruct  = 102
  final val TMap     = 103

  /** The types without parameters, by tag */
  val simpleTypes: IndexedSeq[PType] = IndexedSeq(
    PType.Bool,
    PType.Int32,
    PType.Int64,
    PType.Float64,
    PType.Str,
    PType.Date,
    PType.Timestamp,
    PType.TimestampTz,
    PType.IntervalT,
    PType.Null,
    PType.AnyT,
    PType.TimeT,
    PType.BinaryT
  )

end FragmentTags

/**
  * Literal counts by the pre-order position of each `and`/`or` sub-condition of their condition: a
  * count's key is an [[ExprId]], which never leaves the process
  */
private[distributed] object LiteralCountPositions:
  def subConditions(e: VExpr): IndexedSeq[VExpr] =
    val b                    = IndexedSeq.newBuilder[VExpr]
    def loop(e: VExpr): Unit =
      b += e
      e match
        case AndExpr(l, r) =>
          loop(l)
          loop(r)
        case OrExpr(l, r) =>
          loop(l)
          loop(r)
        case _ =>
    loop(e)
    b.result()
