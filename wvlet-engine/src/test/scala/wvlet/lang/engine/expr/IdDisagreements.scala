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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.Vec

import scala.collection.mutable

/**
  * The pairs of expressions on which [[VExpr.display]], `==`, and [[VExpr.id]] disagree, counted by
  * the field that explains them. A pair that no listed field explains is a failure
  */
class IdDisagreements:
  import IdDisagreements.*

  private val counts      = mutable.TreeMap.empty[String, Int]
  private val unexplained = mutable.ArrayBuffer.empty[String]
  var compared: Long      = 0L

  def add(a: VExpr, b: VExpr): Unit = add(a, a.display, b, b.display)

  /** Compare a and b, whose signatures are `sa` and `sb` */
  def add(a: VExpr, sa: String, b: VExpr, sb: String): Unit =
    compared += 1
    val id = a.id == b.id
    check("sig", sa == sb, id, a, b, sigOmits, idOmits)
    check("==", a == b, id, a, b, equalsMerges, equalsSplits)

  private def check(
      by: String,
      same: Boolean,
      id: Boolean,
      a: VExpr,
      b: VExpr,
      merges: Map[String, String],
      splits: Map[String, String]
  ): Unit =
    if same != id then
      val reasons =
        if same then
          merges
        else
          splits
      val what =
        if same then
          s"equal by ${by}, different by id"
        else
          s"different by ${by}, equal by id"
      val ds = differences(a, b)
      // Of two expressions with one id, the id must leave out everything they differ in
      val explained = same || explains(a, b)
      ds.find(d => explained && reasons.contains(d)) match
        case Some(d) =>
          val k = s"${what}: ${d} (${reasons(d)})"
          counts(k) = counts.getOrElse(k, 0) + 1
        case None =>
          unexplained += s"${what}: ${a.display} / ${b.display} differ in ${differences(a, b)}"

  /** Each disagreement once: what disagrees, the reason, and the number of pairs */
  def summary: Seq[String] = counts.iterator.map((k, n) => s"${n} pairs ${k}").toSeq

  def failures: Seq[String] = unexplained.toSeq.distinct

end IdDisagreements

object IdDisagreements:
  /** What sig leaves out: a match by it may be wrong */
  private val sigOmits = Map(
    "ColRef.ptype"          -> "sig prints the index only",
    "RowFn.ptype"           -> "sig leaves the type out",
    "RowFn.nullSafe"        -> "sig leaves it out",
    "RowFn.elementType"     -> "sig leaves it out",
    "RowFn.volatility"      -> "sig leaves it out",
    "RowFn.ref"             -> "sig prints the constants a call reads, not the call",
    "Arith.ptype"           -> "sig leaves the type out",
    "CaseWhen.ptype"        -> "sig leaves the type out",
    "Coalesce.ptype"        -> "sig leaves the type out",
    "FusedDecimalMul.ptype" -> "sig leaves the type out",
    "CastExpr.textBytes"    -> "sig leaves it out: the rows hold the same text either way",
    "Const.value"           -> "sig of a typed constant doesn't print the value's class",
    "InList.values"         -> "sig of a typed list doesn't print the values' classes"
  )

  /** What the id leaves out, and sig prints */
  private val idOmits = Map("InList.values order" -> "a set")

  /** What == takes as equal */
  private val equalsMerges = Map(
    "Const.value"       -> "0.0 == -0.0, 1 == 1L",
    "InList.values"     -> "0.0 == -0.0, 1 == 1L",
    "RowFn.elementType" -> "a function that defines == by its unit",
    "RowFn.ref"         -> "== compares the functions a reference makes, not the reference"
  )

  /** What == takes as different and the id leaves out */
  private val equalsSplits = Map(
    "RowFn.function"            -> "== compares functions by reference",
    "ColRef.name"               -> "the index is the column",
    "Const.value NaN"           -> "NaN is one value",
    "InList.values NaN"         -> "NaN is one value",
    "IsNullExpr.deferred"       -> "a way to evaluate",
    "InList.substringRegions"   -> "a way to evaluate",
    "InList.asciiBytes"         -> "a way to evaluate",
    "CaseWhen.maskNulls"        -> "a way to evaluate",
    "CaseWhen.selectConsts"     -> "a way to evaluate",
    "CaseWhen.lookup"           -> "a way to evaluate",
    "PerDictEntry.column"       -> "a way to evaluate",
    "PerDictEntry.local"        -> "a way to evaluate",
    "PerSharedDictEntry.column" -> "a way to evaluate",
    "PerSharedDictEntry.local"  -> "a way to evaluate",
    "class of a wrapper"        ->
      "FusedDecimalMul, FusedArith, CompiledExpr, CompiledOutput, TempColumn, and the dictionary wrappers have the id they replace"
  )

  /** Whether the id leaves out everything in which two expressions differ */
  def explains(a: VExpr, b: VExpr): Boolean = differences(a, b).forall(d =>
    idOmits.contains(d) || equalsSplits.contains(d)
  )

  private def isWrapper(e: VExpr): Boolean =
    e match
      case _: FusedDecimalMul | _: FusedArith | _: CompiledExpr | _: CompiledOutput |
          _: TempColumn | _: PerDictEntry | _: PerSharedDictEntry =>
        true
      case _ =>
        false

  private def isNaN(v: Any) =
    v match
      case d: Double =>
        d.isNaN
      case _ =>
        false

  /**
    * The fields in which two expressions differ, compared strictly and at the first difference down
    */
  def differences(a: VExpr, b: VExpr): Seq[String] =
    if a eq b then
      Nil
    else
      (a, b) match
        case (x: Const, y: Const) if isNaN(x.value) && isNaN(y.value) && x.ptype == y.ptype =>
          Seq("Const.value NaN")
        case (x: Product, y: Product) if x.productPrefix == y.productPrefix =>
          x.productElementNames
            .toSeq
            .zip(x.productIterator.zip(y.productIterator))
            .flatMap((n, v) => field(x.productPrefix, n, v._1, v._2))
            .distinct
        case _ if isWrapper(a) || isWrapper(b) =>
          Seq("class of a wrapper")
        case _ =>
          Seq("class")

  private def field(cls: String, name: String, a: Any, b: Any): Seq[String] =
    (a, b) match
      // The id reads how a function is made, unless no reference makes it
      case (x: FnRef, y: FnRef) if cls == "RowFn" && name == "ref" =>
        (x, y) match
          case (_: FnRef.Opaque, _: FnRef.Opaque) =>
            Nil
          case _ if FnRef.idKey(x, null) == FnRef.idKey(y, null) =>
            Nil
          case _ =>
            Seq("RowFn.ref")
      case (x: VExpr, y: VExpr) =>
        differences(x, y)
      case (x: Vec, y: Vec) =>
        if x eq y then
          Nil
        else
          Seq(s"${cls}.${name}")
      case (x: KeyedFn, y: KeyedFn) =>
        if x.key != y.key then
          Seq("RowFn.key")
        else if x.isVolatile != y.isVolatile || x.readsContext != y.readsContext then
          Seq("RowFn.volatility")
        else if x.elementType != y.elementType then
          Seq("RowFn.elementType")
        else if x eq y then
          Nil
        else
          Seq("RowFn.function")
      case (_: KeyedFn, _: Function1[?, ?]) | (_: Function1[?, ?], _: KeyedFn)
          if cls == "RowFn" && name == "f" =>
        Seq("RowFn.key")
      case (x: Function1[?, ?], y: Function1[?, ?]) if cls == "RowFn" && name == "f" =>
        if x eq y then
          Nil
        else
          Seq("RowFn.function")
      case (x: Set[?], y: Set[?]) =>
        val xs = x.toSeq.map(ValueText.typed)
        val ys = y.toSeq.map(ValueText.typed)
        if xs == ys then
          if x.exists(isNaN) then
            Seq(s"${cls}.${name} NaN")
          else
            Nil
        else if xs.toSet == ys.toSet then
          Seq(s"${cls}.${name} order")
        else
          Seq(s"${cls}.${name}")
      case (x: Seq[?], y: Seq[?]) if (x ++ y).exists(hasExpr) =>
        if x.size != y.size then
          Seq(s"${cls}.${name}")
        else
          x.zip(y).flatMap((p, q) => field(cls, name, p, q))
      case ((x1, x2), (y1, y2)) =>
        field(cls, name, x1, y1) ++ field(cls, name, x2, y2)
      case (Some(x), Some(y)) =>
        field(cls, name, x, y)
      case _ =>
        if ValueText.typed(a) == ValueText.typed(b) then
          Nil
        else
          Seq(s"${cls}.${name}")

  private def hasExpr(x: Any): Boolean =
    x match
      case _: VExpr =>
        true
      case (_: VExpr, _) =>
        true
      case _ =>
        false

end IdDisagreements
