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

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.expr.ArgCount.exactly
import wvlet.lang.engine.vector.*

/**
  * A distance or similarity of two lists of numbers, computed in doubles. NULL for a NULL list, and
  * an error for a NULL element or lists of different lengths, as DuckDB. Each measure is an object,
  * so equal calls stay `==`
  */
sealed abstract class VectorDistance(val name: String) extends (Array[Any] => Any):
  /**
    * The measure of two lists of the same length. `na` and `nb` give their squared norms, for the
    * measures that need them
    */
  protected def measure(a: FlatDoubles, b: FlatDoubles, na: => Double, nb: => Double): Double

  /** Whether the measure of empty lists is NULL */
  protected def nullOfEmpty: Boolean = false

  def apply(row: Array[Any]): Any =
    val a = VectorDistance.flatten(name, "left", row(0))
    val b = VectorDistance.flatten(name, "right", row(1))
    checkLengths(a, b)
    if nullOfEmpty && a.isEmpty then
      null
    else
      measure(a, b, VectorKernels.dot(a, a), VectorKernels.dot(b, b))

  private def checkLengths(a: FlatDoubles, b: FlatDoubles): Unit =
    if a.length != b.length then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${name}: vectors must have the same dimensions, but got ${a.length} and ${b.length}"
        )

  /** The measure of every row, reading a list that consecutive rows share (a query vector) once */
  def eval(left: Vec, right: Vec, n: Int): Vec =
    val as                    = VectorDistance.Side(name, "left", left)
    val bs                    = VectorDistance.Side(name, "right", right)
    val out                   = new Array[Double](n)
    var nulls: Array[Boolean] = null
    var i                     = 0
    while i < n do
      if left.isNull(i) || right.isNull(i) || {
          as.moveTo(i)
          bs.moveTo(i)
          checkLengths(as.row, bs.row)
          nullOfEmpty && as.row.isEmpty
        }
      then
        if nulls == null then
          nulls = new Array[Boolean](n)
        nulls(i) = true
      else
        out(i) = measure(as.row, bs.row, as.squaredNorm, bs.squaredNorm)
      i += 1
    DoubleVec(out, nulls)

end VectorDistance

object VectorDistance:
  /** Euclidean (L2) distance */
  case object Euclidean extends VectorDistance("euclidean_distance"):
    protected def measure(a: FlatDoubles, b: FlatDoubles, na: => Double, nb: => Double): Double =
      math.sqrt(VectorKernels.squaredDistance(a, b))

  /** Inner (dot) product */
  case object InnerProduct extends VectorDistance("inner_product"):
    protected def measure(a: FlatDoubles, b: FlatDoubles, na: => Double, nb: => Double): Double =
      VectorKernels.dot(a, b)

  /** Cosine of the angle between two vectors; NaN when one is all zeros */
  case object CosineSimilarity extends VectorDistance("cosine_similarity"):
    override protected def nullOfEmpty: Boolean = true
    protected def measure(a: FlatDoubles, b: FlatDoubles, na: => Double, nb: => Double): Double =
      cosine(a, b, na, nb)

  /** 1 - [[CosineSimilarity]] */
  case object CosineDistance extends VectorDistance("cosine_distance"):
    override protected def nullOfEmpty: Boolean = true
    protected def measure(a: FlatDoubles, b: FlatDoubles, na: => Double, nb: => Double): Double =
      1.0 - cosine(a, b, na, nb)

  // Squared norms in this range neither overflow nor lose digits when multiplied
  private inline val MinSquaredNorm = 1e-140
  private inline val MaxSquaredNorm = 1e140

  private def cosine(a: FlatDoubles, b: FlatDoubles, na: Double, nb: Double): Double =
    val c =
      if na > MinSquaredNorm && na < MaxSquaredNorm && nb > MinSquaredNorm && nb < MaxSquaredNorm
      then
        // One square root of the product: exactly the norm for a vector and itself
        VectorKernels.dot(a, b) / math.sqrt(na * nb)
      else
        val x = unitScaled(a)
        val y = unitScaled(b)
        VectorKernels.dot(x, y) / math.sqrt(VectorKernels.dot(x, x) * VectorKernels.dot(y, y))
    // Rounding may go past 1; NaN stays
    if c > 1.0 then
      1.0
    else if c < -1.0 then
      -1.0
    else
      c

  /** `a` divided by its largest magnitude: NaNs for a zero vector or an infinite element */
  private def unitScaled(a: FlatDoubles): FlatDoubles =
    val out = a.toArray
    var max = 0.0
    out.foreach(x => max = math.max(max, math.abs(x)))
    var i = 0
    while i < out.length do
      out(i) = out(i) / max
      i += 1
    FlatDoubleList(out, 0, out.length)

  /** The rows of one argument, with the flat form and norm of the current row's list */
  private final class Side(name: String, side: String, v: Vec):
    private var current: Any = null
    private var norm: Double = 0.0
    private var hasNorm      = false
    var row: FlatDoubles     = null

    def moveTo(i: Int): Unit =
      val x = v.get(i)
      if !(x.asInstanceOf[AnyRef] eq current.asInstanceOf[AnyRef]) then
        current = x
        row = flatten(name, side, x)
        hasNorm = false

    def squaredNorm: Double =
      if !hasNorm then
        norm = VectorKernels.dot(row, row)
        hasNorm = true
      norm

  private def flatten(name: String, side: String, v: Any): FlatDoubles =
    v match
      case f: FlatDoubles =>
        f
      case _ =>
        val xs  = CollectionArguments.list(name, PType.AnyT, v)
        val out = new Array[Double](xs.size)
        val it  = xs.iterator
        var i   = 0
        while i < out.length do
          out(i) =
            it.next() match
              case null =>
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"${name}: the ${side} vector contains a NULL element")
              case x @ (_: String | _: Boolean | _: Seq[?] | _: Map[?, ?] | _: Blob) =>
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"${name}: the ${side} vector contains a non-numeric element: ${x}")
              case x =>
                ValueOps.toDouble(x)
          i += 1
        FlatDoubleList(out, 0, out.length)

  /** A constant list of numbers in a flat form; null for null */
  private[engine] def constant(name: String, v: Any): FlatDoubles =
    if v == null then
      null
    else
      flatten(name, "query", v).detached

  private def requireNumbers(name: String, arg: VExpr): Unit =
    CollectionArguments.requireList(name, arg)
    arg.ptype match
      case PType.ListT(e) if !e.isNumeric && e != PType.Null && e != PType.AnyT =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"${name} needs lists of numbers, but got a list of ${e.name}")
      case _ =>
        ()

  /**
    * Names, argument counts, and builders: DuckDB's names, which the stdlib variants call, and the
    * stdlib's own
    */
  val registrations: Seq[(Seq[String], ArgCount, Seq[VExpr] => VExpr)] = Seq(
    Euclidean        -> Seq("euclidean_distance", "list_distance"),
    InnerProduct     -> Seq("inner_product", "list_inner_product"),
    CosineSimilarity -> Seq("cosine_similarity", "list_cosine_similarity"),
    CosineDistance   -> Seq("cosine_distance", "list_cosine_distance")
  ).map { (k, names) =>
    (
      names,
      exactly(2),
      { (args: Seq[VExpr]) =>
        args.foreach(requireNumbers(k.name, _))
        RowFn(k.name, args, PType.Float64, k)
      }
    )
  }

end VectorDistance

/**
  * Loops over two flat lists of the same length. Each sums four partial sums, which lets the CPU
  * run the additions in parallel, so the last digits can differ from a sum in order
  */
private[expr] object VectorKernels:

  def dot(a: FlatDoubles, b: FlatDoubles): Double = reduce(a, b)((x, y) => x * y)

  def squaredDistance(a: FlatDoubles, b: FlatDoubles): Double =
    reduce(a, b) { (x, y) =>
      val d = x - y
      d * d
    }

  // One loop per pair of array types, so that no element is read through a virtual call
  private inline def reduce(a: FlatDoubles, b: FlatDoubles)(
      inline f: (Double, Double) => Double
  ): Double =
    a match
      case x: FlatFloatList =>
        val p = x.data
        b match
          case y: FlatFloatList =>
            val q = y.data
            sum(x.from, y.from, x.length)((i, j) => f(p(i).toDouble, q(j).toDouble))
          case y: FlatDoubleList =>
            val q = y.data
            sum(x.from, y.from, x.length)((i, j) => f(p(i).toDouble, q(j)))
      case x: FlatDoubleList =>
        val p = x.data
        b match
          case y: FlatFloatList =>
            val q = y.data
            sum(x.from, y.from, x.length)((i, j) => f(p(i), q(j).toDouble))
          case y: FlatDoubleList =>
            val q = y.data
            sum(x.from, y.from, x.length)((i, j) => f(p(i), q(j)))

  private inline def sum(aFrom: Int, bFrom: Int, n: Int)(
      inline term: (Int, Int) => Double
  ): Double =
    var s0   = 0.0
    var s1   = 0.0
    var s2   = 0.0
    var s3   = 0.0
    var i    = 0
    val even = n - 3
    while i < even do
      s0 += term(aFrom + i, bFrom + i)
      s1 += term(aFrom + i + 1, bFrom + i + 1)
      s2 += term(aFrom + i + 2, bFrom + i + 2)
      s3 += term(aFrom + i + 3, bFrom + i + 3)
      i += 4
    while i < n do
      s0 += term(aFrom + i, bFrom + i)
      i += 1
    (s0 + s1) + (s2 + s3)

end VectorKernels
