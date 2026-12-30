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
package wvlet.lang.compiler

import wvlet.lang.api.ErrorNode
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode
import wvlet.lang.api.TracedError
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.ContextUtil.*
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Finds the file of a node. Inlining the bodies of models and defs mixes nodes of several files,
  * and a span is an offset without a file, so the node is looked up in the parsed text of the
  * definitions that the query can reach by name. No place is better than a wrong one: a node found
  * in two files has none
  */
object SourceLocator:

  /** A node as errors record it, or None for a node that is in no file's text */
  def errorNode(n: SyntaxTreeNode): Option[ErrorNode] =
    if n.isInSqlText || !n.span.exists then
      None
    else
      val (kind, name) =
        n match
          case f: FunctionApply =>
            "call" -> nameOf(f.base)
          case q: QualifiedName =>
            "name" -> q.leafName
          case t: TableRef =>
            "table" -> t.name.leafName
          case t: TableFunctionCall =>
            "table" -> t.name.leafName
          case m: ModelScan =>
            "table" -> m.name.name
          case t: TableScan =>
            "table" -> t.name.name
          // The path of a scan is resolved against the folder
          case _: FileRef | _: FileScan =>
            "file" -> ""
          case _: UnresolvedLimit | _: Limit =>
            "limit" -> ""
          case p: PartialQueryApply =>
            "partial" -> p.partialQueryRef.leafName
          case other =>
            other.nodeName -> ""
      Some(ErrorNode(n.span, kind, name))

  /** Record on the error that it passed through the node */
  def trace(e: TracedError, n: SyntaxTreeNode): Unit = errorNode(n).foreach(e.addErrorNode)

  /**
    * The place of the innermost node that exactly one of the files has
    *
    * @param nodes
    *   the nodes of the error, innermost first
    * @param root
    *   the statement that failed, in the parsed plan of the unit
    * @param columnNotFound
    *   whether the innermost node is a column that wasn't found, which can be an unbound parameter
    */
  def locate(
      nodes: List[ErrorNode],
      unit: CompilationUnit,
      root: LogicalPlan,
      units: List[CompilationUnit],
      columnNotFound: Boolean
  ): Option[SourceLocation] =
    if nodes.isEmpty then
      None
    else
      val wanted = nodes.toSet
      val found  = mutable.Map.empty[ErrorNode, List[Place]]
      reachableFrom(unit, root, units).foreach { (u, definition) =>
        visit(definition) { n =>
          errorNode(n)
            .filter(wanted.contains)
            .foreach(k => found(k) = Place(u, definition, n) :: found.getOrElse(k, Nil))
        }
      }
      // A parameter that isn't bound is a mistake of the call, not of the definition that reads it
      val unbound = nodes
        .headOption
        .toList
        .flatMap(k => found.getOrElse(k, Nil))
        .filter(p => columnNotFound && isParameter(p.node, p.definition))
        .map(_.definition)
      nodes
        .iterator
        .flatMap { k =>
          val places = found.getOrElse(k, Nil)
          places.map(_.unit).distinct match
            case List(u) if !u.isPreset && !places.exists(p => unbound.exists(_ eq p.definition)) =>
              Some(u.sourceFile.sourceLocationAt(startOf(places.head.node)))
            case _ =>
              None
        }
        .nextOption()
  end locate

  /**
    * The place of an error that recorded the nodes it passed through, by [[locate]]. An error is
    * worth reporting without its place, so this never fails
    */
  def placeOf(
      e: Throwable,
      unit: CompilationUnit,
      root: LogicalPlan,
      units: => List[CompilationUnit]
  ): Option[SourceLocation] =
    try
      TracedError.nodesOf(e) match
        case Nil =>
          None
        case nodes =>
          val columnNotFound =
            e match
              case w: WvletLangException =>
                w.statusCode == StatusCode.COLUMN_NOT_FOUND
              case _ =>
                false
          locate(nodes, unit, root, units, columnNotFound)
    catch
      case NonFatal(_) =>
        None

  private case class Place(unit: CompilationUnit, definition: SyntaxTreeNode, node: SyntaxTreeNode)

  private def isParameter(n: SyntaxTreeNode, definition: SyntaxTreeNode): Boolean =
    val params =
      definition match
        case m: ModelDef =>
          m.params
        case q: PartialQueryDef =>
          q.params
        case f: TopLevelFunctionDef =>
          f.functionDef.args
        case f: FunctionDef =>
          f.args
        case _ =>
          Nil
    n match
      case i: Identifier =>
        params.exists(_.name.name == i.leafName)
      case _ =>
        false

  /**
    * The place of a node that the context's unit compiles, which can be the body of another file's
    * definition
    */
  def locationOf(node: SyntaxTreeNode)(using ctx: Context): SourceLocation =
    val unit = ctx.compilationUnit
    val key  = errorNode(node)
    val own  = ctx.sourceLocationAt(node.span)
    locate(key.toList, unit, unit.unresolvedPlan, ctx.global.getAllCompilationUnits, false) match
      case Some(loc) =>
        loc
      case None =>
        // E.g., the name of a quoted column, which is rewritten
        val name = key.map(_.name).getOrElse("")
        // A copy of the definition in another file makes the place ambiguous
        if name.nonEmpty && node.span.exists &&
          unit.sourceFile.getContentAsString.startsWith(name, startOf(node))
        then
          own
        else
          SourceLocation.NoSourceLocation

  private def nameOf(e: Expression): String =
    e match
      case n: NameExpr =>
        n.leafName
      case _ =>
        ""

  // The span of a method call starts at its arguments, and that of a column of one without arguments
  // after them, so a call is at its name
  @annotation.tailrec
  private def startOf(n: SyntaxTreeNode): Int =
    n match
      case FunctionApply(d: DotRef, _, _, _, _, _) if d.name.span.exists =>
        d.name.span.start
      case f: FunctionApply if f.base.span.exists =>
        startOf(f.base)
      case a: Alias =>
        startOf(a.expr)
      case s: SingleColumn if s.expr.span.exists =>
        startOf(s.expr)
      case _ =>
        n.span.start

  // childNodes covers all fields, unlike `children`, which leaves out the bodies of definitions
  private def visit(n: SyntaxTreeNode)(f: SyntaxTreeNode => Unit): Unit =
    f(n)
    n.childNodes.foreach(visit(_)(f))

  /**
    * The statement and the definitions it can reach. Names are matched by their last part, so that
    * this has too many definitions rather than too few
    */
  private def reachableFrom(
      unit: CompilationUnit,
      root: LogicalPlan,
      units: List[CompilationUnit]
  ): List[(CompilationUnit, SyntaxTreeNode)] =
    val all = (unit :: units).distinct
    // A unit that isn't parsed in this compilation has an empty plan
    val defs =
      all
        .flatMap(u => definitions(u.unresolvedPlan).map((name, d) => name -> (u, d)))
        .groupMap(_._1)(_._2)
    val result = mutable.ListBuffer.empty[(CompilationUnit, SyntaxTreeNode)]
    val seen   = java.util.IdentityHashMap[SyntaxTreeNode, Unit]()
    val queue  = mutable.Queue[(CompilationUnit, SyntaxTreeNode)](unit -> root)

    def add(x: (CompilationUnit, SyntaxTreeNode)): Unit =
      if !seen.containsKey(x._2) then
        seen.put(x._2, ())
        queue += x

    while queue.nonEmpty do
      val x = queue.dequeue()
      result += x
      visit(x._2) {
        case n: NameExpr =>
          defs.getOrElse(n.leafName, Nil).foreach(add)
        case f: FileRef if f.filePath.endsWith(".wv") || f.filePath.endsWith(".sql") =>
          all
            .filter(u => f.filePath.endsWith(u.sourceFile.fileName))
            .foreach(u => add(u -> u.unresolvedPlan))
        case _ =>
      }
    result.toList

  end reachableFrom

  private def definitions(plan: LogicalPlan): List[(String, SyntaxTreeNode)] =
    plan match
      case p: PackageDef =>
        p.statements.flatMap(definitions)
      case m: ModelDef =>
        List(m.name.name -> m)
      case v: ValDef =>
        List(v.name.name -> v)
      case q: PartialQueryDef =>
        List(q.name.name -> q)
      case f: TopLevelFunctionDef =>
        List(f.functionDef.name.name -> f)
      case t: TypeDef =>
        t.elems
          .collect { case f: FunctionDef =>
            f.name.name -> f
          }
      case other =>
        val names = List.newBuilder[(String, SyntaxTreeNode)]
        other.traverse { case s: SelectAsAlias =>
          names += s.target.leafName -> other
        }
        names.result()

end SourceLocator
