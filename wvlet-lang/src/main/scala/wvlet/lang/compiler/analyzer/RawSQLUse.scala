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

import wvlet.lang.compiler.SourceIO
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.Type
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * What a definition or a statement, as parsed, says about raw SQL
  *
  * @param defined
  *   the names that bring the raw SQL into what uses them, in lower case. None for a statement
  * @param models
  *   the models it defines, which are checked where they are scanned
  * @param hasRawSQL
  *   whether its own text has raw SQL
  * @param uses
  *   every name in it, in lower case
  */
private[compiler] case class RawSQLUse(
    defined: Set[String],
    models: Set[String],
    hasRawSQL: Boolean,
    uses: Set[String]
):
  def isDefinition: Boolean = defined.nonEmpty || models.nonEmpty

  /** Whether it has raw SQL, itself or through one of the `names` that bring some */
  def reaches(names: Set[String]): Boolean = hasRawSQL || uses.exists(names.contains)

private[compiler] object RawSQLUse:

  /**
    * Apply `f` to the nodes directly under `n`. Unlike `children`, which a node may override to
    * hide some, this looks into every field, also into tuples and values that aren't nodes
    */
  def foreachChild(n: SyntaxTreeNode)(f: SyntaxTreeNode => Unit): Unit =
    def loop(x: Any): Unit =
      x match
        case c: SyntaxTreeNode =>
          f(c)
        case _: Type | _: String =>
        case xs: Iterable[?]     =>
          xs.foreach(loop)
        case p: Product =>
          p.productIterator.foreach(loop)
        case _ =>
    n.productIterator.foreach(loop)

  /** Whether the text of the string becomes SQL as it is */
  def isRawSQL(s: InterpolatedString): Boolean =
    s.prefix.fullName != "s" && s.prefix.fullName != FlowShell.Prefix

  /** The statements of a parsed unit, one by one */
  def statementsOf(plan: LogicalPlan): List[LogicalPlan] =
    plan match
      case p: PackageDef =>
        p.statements.flatMap(statementsOf)
      case other =>
        List(other)

  def of(statement: LogicalPlan): List[RawSQLUse] =
    def lower(name: String) = name.toLowerCase
    statement match
      case m: ModelDef =>
        List(read(m).copy(models = Set(m.name.name)))
      case f: TopLevelFunctionDef =>
        List(read(f).copy(defined = Set(lower(f.functionDef.name.name))))
      case p: PartialQueryDef =>
        List(read(p).copy(defined = Set(lower(p.name.name))))
      case e: ExtendDef =>
        // A mapping applies to a table of its name without being called
        read(e).copy(defined = Set(lower(e.name.leafName))) :: e.defs.map(ofFunction)
      case t: TypeDef =>
        val (functions, fields) = t.elems.partition(_.isInstanceOf[FunctionDef])
        read(t.copy(elems = fields)).copy(defined = Set(lower(t.name.name))) ::
          functions.collect { case f: FunctionDef =>
            ofFunction(f)
          }
      case a: TypeAlias =>
        List(read(a).copy(defined = Set(lower(a.alias.leafName))))
      case i: Import =>
        i.alias.map(a => read(i).copy(defined = Set(lower(a.leafName)))).toList
      case v: ValDef =>
        // Its value is computed where it is defined, and used by its name in other files
        val use = read(v)
        List(use, use.copy(defined = Set(lower(v.name.name))))
      case f: FlowDef =>
        // A flow may start by itself, or with `run flow` in another file
        val use = read(f)
        List(use, use.copy(defined = Set(lower(f.name.name))))
      case other =>
        List(read(other))
    end match

  end of

  def ofExpression(e: Expression): RawSQLUse = read(e)

  /** Whether a user wrote `sql"..."` somewhere in `n` */
  def hasSQL(n: SyntaxTreeNode): Boolean =
    n match
      case s: InterpolatedString if s.prefix.fullName == "sql" && !s.isFromStdLib =>
        true
      case _ =>
        var found = false
        foreachChild(n)(c => found ||= hasSQL(c))
        found

  /** What the statements of a unit say, and the file as a whole, which `from 'query.wv'` reads */
  def ofUnit(fileName: String, plan: LogicalPlan): List[RawSQLUse] =
    val uses = statementsOf(plan).flatMap(of)
    RawSQLUse(
      Set(fileKey(fileName)),
      Set.empty,
      uses.exists(_.hasRawSQL),
      uses.flatMap(_.uses).toSet
    ) :: uses

  // Covers every file that `Context.findCompilationUnit` may find for the path
  private def fileKey(path: String): String = s"file:${SourceIO.fileName(path)}"

  private def ofFunction(f: FunctionDef): RawSQLUse = read(f).copy(defined =
    Set(f.name.name.toLowerCase)
  )

  private def read(n: SyntaxTreeNode): RawSQLUse =
    var hasRawSQL                     = false
    val uses                          = Set.newBuilder[String]
    def loop(n: SyntaxTreeNode): Unit =
      n match
        case s: InterpolatedString if isRawSQL(s) && !s.isFromStdLib =>
          hasRawSQL = true
        case _: RawSQL | _: RawJSON =>
          hasRawSQL = true
        case f: FileRef =>
          uses += fileKey(f.filePath)
        case i: Identifier =>
          uses += i.leafName.toLowerCase
        case _ =>
      foreachChild(n)(loop)
    loop(n)
    RawSQLUse(Set.empty, Set.empty, hasRawSQL, uses.result())

  /** The names in `uses` that bring raw SQL, themselves or through others */
  def namesWithRawSQL(uses: Iterable[RawSQLUse]): Set[String] =
    val definitions = uses.filter(_.defined.nonEmpty).toList
    def loop(known: Set[String], rest: List[RawSQLUse]): Set[String] =
      val (found, others) = rest.partition(_.reaches(known))
      if found.isEmpty then
        known
      else
        loop(known ++ found.flatMap(_.defined), others)
    loop(Set.empty, definitions)

end RawSQLUse
