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
package wvlet.lang.engine

import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.distributed.FragmentCodec
import wvlet.lang.engine.distributed.LocalObjects
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.VExprs
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.vector.PType

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters.*

/**
  * Runs every runtime plan with the function of each [[RowFn]] made again from its [[FnRef]], and
  * the source of each scan opened again from its descriptor, as a worker process would, so that a
  * query returns its rows only if every reference makes a function that behaves as the original and
  * every descriptor opens the same data. Records the kinds of functions and the sources it can't
  * make again
  */
class RebindAccelerator extends PlanAccelerator:
  def name: String = "rebind"

  private val opaque     = ConcurrentHashMap.newKeySet[String]()
  private val rebound    = AtomicLong()
  private val entries    = ConcurrentHashMap.newKeySet[String]()
  private val sources    = ConcurrentHashMap.newKeySet[String]()
  private val localKind  = ConcurrentHashMap.newKeySet[String]()
  private val roundTrips = AtomicLong()
  private val reopened   = AtomicLong()

  /** The kinds and signatures of the row functions without a resolvable reference */
  def opaqueFunctions: Set[String] = opaque.asScala.toSet

  /** The registry entries of the row functions made again */
  def reboundEntries: Set[String] = entries.asScala.toSet

  /** The classes of the scanned sources without a descriptor */
  def opaqueSources: Set[String] = sources.asScala.toSet

  /** The number of scanned sources opened again from their descriptors */
  def reopenedCount: Long = reopened.get()

  /** The kinds of objects that plan fragments referred to without holding them */
  def localKinds: Set[String] = localKind.asScala.toSet

  /** The number of plans run from their decoded fragments */
  def roundTripCount: Long = roundTrips.get()

  /** The number of row functions made again */
  def reboundCount: Long = rebound.get()

  def accelerate(p: RuntimePlan, cpu: RuntimePlan => Operator): Option[Operator] =
    val memo = java.util.HashMap[RowFn, RowFn]()
    Some(cpu(roundTrip(reopen(RebindAccelerator.mapExprs(p, rebind(_, memo))))))

  private def rebind(e: VExpr, memo: java.util.HashMap[RowFn, RowFn]): VExpr =
    e match
      case r: RowFn =>
        val known = memo.get(r)
        if known != null then
          known
        else
          val args = r.args.map(rebind(_, memo))
          val x    =
            r.ref match
              case FnRef.Opaque(reason) =>
                opaque.add(s"${reason}: ${r.name}")
                r.withArgs(args)
              case original =>
                // Lambda entries hold their bound bodies, whose functions are made again too
                val ref: FnRef.Scalar | FnRef.Named =
                  original match
                    case FnRef.Named(entry, params) =>
                      entries.add(entry)
                      FnRef.Named(entry, params.map(rebindParam(_, memo)))
                    case s: FnRef.Scalar =>
                      s
                    case other =>
                      throw AssertionError(s"Unexpected reference ${other}")
                val x    = RowFn.of(r.name, args, r.ptype, ref, r.nullSafe)
                val same = r.withArgs(args)
                if x.display != same.display || x.id != same.id || x.isVolatile != r.isVolatile ||
                  keyedTraits(x.f) != keyedTraits(r.f)
                then
                  throw AssertionError(s"${ref} made ${x.display}, not ${r.display}")
                rebound.incrementAndGet()
                x
          memo.put(r, x)
          x
        end if
      case other if other.children.isEmpty =>
        other
      case other =>
        try
          VExprs.mapChildren(other, rebind(_, memo))
        catch
          case _: IllegalStateException =>
            if hasRowFn(other) then
              opaque.add(s"unmappable: ${other.getClass.getSimpleName}")
            other

  // The plan decoded from its fragment, which must explain as the plan does
  private def roundTrip(p: RuntimePlan): RuntimePlan =
    val locals  = LocalObjects.table()
    val decoded = FragmentCodec.decode(FragmentCodec.encode(p, locals), locals)
    if decoded.explain != p.explain then
      throw AssertionError(s"The decoded plan:\n${decoded.explain}\ndiffers from:\n${p.explain}")
    localKind.addAll(locals.kinds.asJava)
    roundTrips.incrementAndGet()
    decoded

  // Every scan reads a source opened again from its descriptor, as a worker process would open it
  private def reopen(p: RuntimePlan): RuntimePlan =
    p.withChildren(p.children.map(reopen)) match
      case s: RuntimePlan.Scan =>
        s.source.descriptor match
          case Some(d) =>
            val o = SourceDescriptor.open(d)
            if o.descriptor != Some(d) || o.schema != s.source.schema then
              throw AssertionError(s"${d} opened ${o.descriptor} of ${o.schema}")
            reopened.incrementAndGet()
            s.copy(source = o)
          case None =>
            sources.add(s.source.getClass.getSimpleName)
            s
      case other =>
        other

  private def keyedTraits(f: Array[Any] => Any): Option[(PType, Boolean)] =
    f match
      case k: KeyedFn =>
        Some((k.elementType, k.readsContext))
      case _ =>
        None

  private def rebindParam(p: Any, memo: java.util.HashMap[RowFn, RowFn]): Any =
    p match
      case e: VExpr =>
        rebind(e, memo)
      case xs: Seq[?] =>
        xs.map(rebindParam(_, memo))
      case other =>
        other

  private def hasRowFn(e: VExpr): Boolean = e.isInstanceOf[RowFn] || e.children.exists(hasRowFn)

end RebindAccelerator

object RebindAccelerator:
  /** The plan with every expression of every node replaced with `f` of it */
  def mapExprs(p: RuntimePlan, f: VExpr => VExpr): RuntimePlan =
    import RuntimePlan.*
    def b(x: BExpr): BExpr       = BExpr(f(x.expr))
    def k(o: OrderKey): OrderKey = o.copy(expr = b(o.expr))
    p.withChildren(p.children.map(mapExprs(_, f))) match
      case x: Filter =>
        x.copy(cond = b(x.cond))
      case x: Project =>
        x.copy(exprs = x.exprs.map(b))
      case x: Sort =>
        x.copy(keys = x.keys.map(k))
      case x: Aggregate =>
        x.copy(
          keys = x.keys.map(b),
          calls = x.calls.map(c => c.copy(args = c.args.map(b), filter = c.filter.map(b)))
        )
      case x: Join =>
        x.copy(
          leftKeys = x.leftKeys.map(b),
          rightKeys = x.rightKeys.map(b),
          residual = x.residual.map(b)
        )
      case x: AsOfJoin =>
        x.copy(
          leftKeys = x.leftKeys.map(b),
          rightKeys = x.rightKeys.map(b),
          leftValue = b(x.leftValue),
          rightValue = b(x.rightValue)
        )
      case x: InnerJoins =>
        x.copy(conds = x.conds.map(c => c.copy(cond = b(c.cond))))
      case x: Components =>
        x.copy(src = b(x.src), dst = b(x.dst))
      case x: Reach =>
        x.copy(src = b(x.src), dst = b(x.dst), seed = x.seed.map(b))
      case x: Window =>
        x.copy(calls =
          x.calls
            .map(c =>
              c.copy(
                args = c.args.map(b),
                partitionBy = c.partitionBy.map(b),
                orderBy = c.orderBy.map(k)
              )
            )
        )
      case x: Unnest =>
        x.copy(lists = x.lists.map(b))
      case x: TableFunction =>
        x.copy(args = x.args.map(b))
      case x: SearchText =>
        x.copy(texts = x.texts.map(b))
      case x: Nearest =>
        x.copy(vector = b(x.vector))
      case other @ (
            _: Scan | _: Values | _: Limit | _: Union | _: SetOp | _: Distinct | _: Sample |
            _: CTERef
          ) =>
        other
    end match

  end mapExprs

end RebindAccelerator
