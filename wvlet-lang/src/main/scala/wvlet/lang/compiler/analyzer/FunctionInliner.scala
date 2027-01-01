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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.Span
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.search.SearchQuery
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.ContextLogSupport
import wvlet.lang.compiler.MethodSymbolInfo
import wvlet.lang.compiler.MultipleSymbolInfo
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.PartialQuerySymbolInfo
import wvlet.lang.compiler.QueryLimits
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.SymbolInfo
import wvlet.lang.compiler.TermName
import wvlet.lang.compiler.TypeName
import wvlet.lang.compiler.TypeSymbolInfo
import wvlet.lang.compiler.WvletEngineFunctionNames
import wvlet.lang.compiler.ContextUtil.*
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.typer.ArgumentTypeCheck
import wvlet.lang.compiler.typer.Typer
import wvlet.lang.compiler.typer.TyperRules
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.ext.NativeFunction
import wvlet.lang.compiler.parser.KnownMistakes
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.TypeParameter
import wvlet.lang.model.DataType.UnknownType
import wvlet.lang.model.DataType.VarArgType
import wvlet.lang.model.RelationType
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.Type.FunctionType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import java.util.IdentityHashMap

/**
  * Stack-based inlining of function bodies and partial queries with cycle detection and depth
  * guards.
  *
  * The active inlining path is threaded explicitly as a stack of symbols (innermost first) because
  * callers may run inside traversals that do not push per-frame Contexts.
  */
object FunctionInliner extends ContextLogSupport:

  private def lookupType(name: Name, context: Context): Option[Symbol] = context.findSymbolByName(
    name
  )

  /**
    * The definitions whose methods a value of the type has: the one that the name means, then the
    * standard library's, as another definition of a standard type adds to it. One with columns is a
    * type of its own
    */
  private[analyzer] def typeDefinitions(name: Name, context: Context): List[Symbol] =
    def hasColumns(sym: Symbol): Boolean =
      sym.tree match
        case t: TypeDef =>
          t.isTableDef || t.elems.exists(_.isInstanceOf[FieldDef])
        case _ =>
          false
    lookupType(name, context) match
      case None =>
        Nil
      case Some(sym) if hasColumns(sym) =>
        List(sym)
      case Some(sym) =>
        val standard = context.visibleDefinitions(name).find(_.unit.isPreset).map(_.symbol)
        sym :: standard.filter(_ ne sym).toList

  /**
    * Find the definitions of a member in those of a type, walking its `extends` parents (#2012)
    * when the member is not defined in the type's own scope. Own defs shadow mixed-in ones, and
    * later parents take precedence (`extends a, b` means b refines a), so parents are consulted
    * right-to-left, depth-first. Cycle-guarded by the visited set of type names.
    */
  private def findMembersInHierarchy(
      typeName: Name,
      methodName: TermName,
      visited: Set[Name],
      context: Context
  ): List[SymbolInfo] = typeDefinitions(typeName, context).flatMap { sym =>
    val ownMember = sym.symbolInfo.findMember(methodName)
    if ownMember != Symbol.NoSymbol then
      List(ownMember.symbolInfo)
    else
      sym.tree match
        case td: TypeDef =>
          td.parents
            .reverseIterator
            .map(p => Name.typeName(p.leafName))
            .filterNot(visited.contains)
            .map(p => findMembersInHierarchy(p, methodName, visited + p, context))
            .find(_.nonEmpty)
            .getOrElse(Nil)
        case _ =>
          Nil
  }

  /**
    * Collect every method member callable on the type named `typeName`, for LSP member completion
    * and hover (#2018). Mirrors the precedence of [[findMembersInHierarchy]]: the type's own defs
    * come first and shadow mixed-in ones, then `extends` parents are consulted right-to-left,
    * depth-first, cycle-guarded. Among same-name variants of one scope, definitions scoped to an
    * engine other than the compile target are dropped when a variant matching the target (or a
    * dialect-neutral one) exists; arity overloads are all kept.
    */
  private[compiler] def memberMethodsInHierarchy(
      typeName: Name,
      context: Context
  ): List[MethodSymbolInfo] =
    val visited   = scala.collection.mutable.Set[Name](typeName)
    val seenNames = scala.collection.mutable.Set.empty[Name]
    val buf       = List.newBuilder[MethodSymbolInfo]

    def loop(sym: Symbol): Unit =
      val ownMethods = sym
        .symbolInfo
        .members
        .flatMap(m => flattenSymbolInfos(m.symbolInfo))
        .collect { case m: MethodSymbolInfo =>
          m
        }
      // A name already collected at an inner (higher-precedence) level shadows this scope's
      // definition of the same name
      val fresh = ownMethods.filterNot(m => seenNames.contains(m.name))
      seenNames ++= fresh.map(_.name)
      fresh
        .map(_.name)
        .distinct
        .foreach { name =>
          val variants = fresh.filter(_.name == name)
          buf ++= preferNonZero(variants, dialectScore(_, context))
        }
      sym.tree match
        case td: TypeDef =>
          td.parents
            .reverse
            .foreach { p =>
              val parentName = Name.typeName(p.leafName)
              if !visited.contains(parentName) then
                visited += parentName
                typeDefinitions(parentName, context).foreach(loop)
            }
        case _ =>
    end loop

    typeDefinitions(typeName, context).foreach(loop)
    buf.result()

  end memberMethodsInHierarchy

  private def flattenSymbolInfos(si: SymbolInfo): List[SymbolInfo] =
    si match
      case MultipleSymbolInfo(s1, s2) =>
        flattenSymbolInfos(s1) ++ flattenSymbolInfos(s2)
      case other =>
        List(other)

  private def contextNamesOf(m: MethodSymbolInfo): Set[String] =
    m.defContexts.map(_.contextType.leafName.toLowerCase).toSet

  /**
    * The dialect preference of a method definition for the current compile target: higher when one
    * of its `in <context>` scopes names a more specific context in the target's
    * [[DBType.dialectContextChain]] (`in wvlet` over `in duckdb` on the wvlet engine, 2 for the
    * target's own context elsewhere), 1 when it is dialect-neutral, and 0 when it is scoped to a
    * different engine. A generated engine catalog (`= native` defs bundled in the standard library)
    * is not inherited through the chain unless the target engine binds the name: the wvlet engine
    * runs the hand-written `in duckdb` variants but not every DuckDB function
    */
  private def dialectScore(m: MethodSymbolInfo, context: Context): Int =
    val chain = context.dbType.dialectContextChain
    contextScore(contextNamesOf(m), context) match
      case s
          // Inherited through the chain: scoped (> 1), not to the target's own context
          if s > 1 && s < chain.size + 1 && m.compilationUnit.isPreset && isEngineNative(m) && !(
            context.dbType.checksFunctionNames &&
              WvletEngineFunctionNames.names.contains(m.name.name.toLowerCase)
          ) =>
        0
      case s =>
        s

  /**
    * The dialect preference of a definition scoped to `contextNames` (lower-cased) for the compile
    * target, as [[dialectScore]] ranks it apart from the engine catalogs
    */
  private def contextScore(contextNames: Set[String], context: Context): Int =
    val chain = context.dbType.dialectContextChain
    if contextNames.isEmpty then
      1
    else
      chain.indexWhere(contextNames.contains) match
        case -1 =>
          0
        case i =>
          chain.size + 1 - i

  /**
    * Drop the variants scoped to other engines. A target that checks function names
    * ([[DBType.checksFunctionNames]]) drops them even when nothing else is left, so that a call
    * only another engine defines stays unresolved and is reported; other targets keep the whole
    * pool as a lenient fallback
    */
  private def dialectCompatible(
      pool: List[MethodSymbolInfo],
      context: Context
  ): List[MethodSymbolInfo] =
    if context.dbType.checksFunctionNames then
      pool.filter(dialectScore(_, context) > 0)
    else
      pool.filter(dialectScore(_, context) > 0) match
        case Nil =>
          // Hive spells NaN, regular expressions, and dates in its own ways, so another engine
          // could run its variant and return other rows
          pool.filterNot(contextNamesOf(_).contains(DBType.Hive.toString.toLowerCase)) match
            case Nil =>
              pool
            case others =>
              others
        case matching =>
          matching

  private def preferNonZero(
      pool: List[MethodSymbolInfo],
      score: MethodSymbolInfo => Int
  ): List[MethodSymbolInfo] =
    val matching = pool.filter(score(_) > 0)
    if matching.nonEmpty then
      matching
    else
      pool

  /**
    * The rank of a method definition among same-name variants that are equally arity- and
    * dialect-compatible (lower wins, compared as a tuple):
    *   - user (non-preset) definitions shadow the standard library
    *   - hand-written bodies shadow engine-native passthrough defs (e.g. generated by `wvlet
    *     catalog import`), preserving the duplicate-name shadowing contract of issue #93
    *   - a variant scoped to the target engine wins over a dialect-neutral one
    */
  private def variantRank(m: MethodSymbolInfo, context: Context): (Int, Int, Int) = (
    if m.compilationUnit.isPreset then
      1
    else
      0
    ,
    if isEngineNative(m) then
      1
    else
      0
    ,
    -dialectScore(m, context)
  )

  /**
    * Select the method definition that fits the compile target among same-name variants (dialect
    * extensions like `def f in duckdb` / `def f in trino`, or arity overloads). Argument-count
    * compatibility is applied first so that an overload for a different arity never shadows a
    * matching one, then variants scoped to a different engine are dropped, and the remaining
    * candidates are ranked by [[variantRank]]. When nothing matches the target dialect (e.g. a
    * td_trino-only function compiled for DuckDB) the first variant is kept, preserving the previous
    * lenient behavior for single definitions.
    */
  private[analyzer] def selectMethodVariant(
      symbolInfos: List[SymbolInfo],
      knownArgs: List[FunctionArg],
      context: Context
  ): Option[MethodSymbolInfo] =
    val all = symbolInfos
      .flatMap(flattenSymbolInfos)
      .collect { case m: MethodSymbolInfo =>
        m
      }
    val candidates =
      if context.dbType.checksFunctionNames then
        dialectCompatible(all, context)
      else
        all
    // Definitions that the call's positional arguments fill (up to defaults) come first. When none
    // does, a stdlib definition would read the missing parameter as a column, so the call stays as
    // written; other definitions report the missing argument when bound, as do named arguments.
    // No arguments may also be a lookup by name only, which keeps every definition
    val fitting =
      if knownArgs.exists(_.name.isDefined) then
        candidates
      else
        candidates.filterNot(lacksArgument(_, knownArgs.size)) match
          case Nil if knownArgs.isEmpty =>
            candidates
          case Nil =>
            candidates.filterNot(_.compilationUnit.isPreset)
          case fit =>
            fit
    fitting match
      case Nil =>
        None
      case single :: Nil =>
        Some(single)
      case multiple =>
        def arityScore(m: MethodSymbolInfo): Int =
          val ftArgs     = m.ft.args
          val hasVarArgs = ftArgs.exists(_.dataType.isInstanceOf[VarArgType])
          if knownArgs.size == ftArgs.size then
            2
          else if hasVarArgs || knownArgs.size <= ftArgs.size then
            // Fewer arguments than parameters, filled by default values
            1
          else
            0

        val arityCompatible = preferNonZero(multiple, arityScore)
        val dialectPool     = dialectCompatible(arityCompatible, context)
        // A stable sort keeps the lookup order (locals, then source file name order) among
        // equally ranked variants
        dialectPool.sortBy(m => (variantRank(m, context), -arityScore(m))).headOption
  end selectMethodVariant

  /** Whether `m` has a parameter without a default past `count` positional arguments */
  private def lacksArgument(m: MethodSymbolInfo, count: Int): Boolean = m
    .ft
    .args
    .drop(count)
    .exists(p => !m.argDefaults.contains(p.name) && !p.dataType.isInstanceOf[VarArgType])

  /**
    * Select the method definition for a bare member reference (a DotRef with no argument list, e.g.
    * `expr.upper`). Only variants callable without arguments are considered (no-arg variants first,
    * then those whose parameters all have default values), but they may coexist with arg-taking
    * overloads of the same name (e.g. `mk_string` and `mk_string(separator)`): the Typer resolves a
    * FunctionApply and its base DotRef as one unit, so a DotRef reaching this path is genuinely
    * bare and can never swallow an enclosing call's arguments.
    */
  private[analyzer] def selectBareMethodVariant(
      symbolInfos: List[SymbolInfo],
      context: Context
  ): Option[MethodSymbolInfo] =
    val candidates = symbolInfos
      .flatMap(flattenSymbolInfos)
      .collect { case m: MethodSymbolInfo =>
        m
      }
    val pool = dialectCompatible(candidates, context).filter(_.isCallableWithoutArgs)
    pool
      .sortBy(m => (m.compilationUnit.isPreset, m.ft.args.nonEmpty, variantRank(m, context)))
      .headOption

  /**
    * The maximum depth of nested function/partial-query inlining, used as a safety net against
    * runaway expansion. Mirrors the model expansion depth limit in GenSQL.
    */
  inline val maxInlineExpansionDepth = 100

  /** A field hides a method of the same name, as in `s.size` of `{size: 1} as s` */
  private[compiler] def isStructField(qualifier: Expression, field: NameExpr): Boolean =
    qualifier.dataType match
      case r: DataType.RecordType =>
        r.hasField(field.leafName)
      case _ =>
        false

  /**
    * Find a corresponding MethodSymbolInfo for the given function expression. With `bareMember` the
    * expression is treated as a member reference without an argument list, which resolves only to
    * no-arg definitions (see [[selectBareMethodVariant]])
    * @param f
    * @param context
    * @return
    */
  def findFunctionDef(
      f: Expression,
      knownArgs: List[FunctionArg] = Nil,
      bareMember: Boolean = false,
      isCall: Boolean = false
  )(using context: Context): Option[MethodSymbolInfo] =

    f match
      case fa: FunctionApply =>
        findFunctionDef(fa.base, fa.args, isCall = true)
      case i: Identifier =>
        // Collect every visible definition of the name so that dialect-specific variants
        // defined in different compilation units (e.g. per-engine function catalogs) are
        // all considered
        val symbolInfos = context.findAllSymbolsByName(i.toTermName).map(_.symbolInfo)
        selectMethodVariant(symbolInfos, knownArgs, context)
      case DotRef(qual, field: Identifier, _, _) if !isCall && isStructField(qual, field) =>
        None
      case d @ DotRef(qual, method: Identifier, _, _) =>
        val methodName = method.toTermName
        val qualType   =
          if qual.dataType.isResolved then
            qual.dataType
          else
            // The new Typer assigns types to the tpe field instead of rewriting nodes with
            // resolved dataTypes, so fall back to tpe before giving up
            qual.tpe match
              case dt: DataType if dt.isResolved =>
                dt
              case dt: DataType if lookupType(dt.typeName, context).isDefined =>
                // A generic type with unbound type parameters (e.g. array[A] returned from an
                // inlined function) is not fully resolved, but its members can still be looked
                // up by the type name so that chained calls like a.sort.mk_string(',') resolve
                dt
              case _ if lookupType(qual.dataType.typeName, context).isDefined =>
                // Same for a generic dataType recorded by resolveFunctionApply's withDataType
                // (e.g. a.concat([9]).mk_string(',') where concat declares array[A])
                qual.dataType
              case _ =>
                DataType.AnyType

        def memberOf(baseType: DataType): Option[MethodSymbolInfo] =
          val typeName = baseType.typeName
          val members  = findMembersInHierarchy(typeName, methodName, Set(typeName), context)
          val selected =
            if bareMember then
              selectBareMethodVariant(members, context)
            else
              selectMethodVariant(members, knownArgs, context)
          selected
            .map { mi =>
              // Find the owner type of the method to build generic type mappings
              mi.owner.symbolInfo match
                case ownerType: TypeSymbolInfo =>
                  val typeMap: Map[TypeName, DataType] = ownerType
                    .typeParams
                    .zipAll(baseType.typeParams, UnknownType, UnknownType)
                    .collect { case (t1: TypeParameter, t2) =>
                      t1.typeName -> (
                        if ownerType.name.name == "array" then
                          AggregationFunctions.elementTypeFor(methodName.name, t2)
                        else
                          t2
                      )
                    }
                    .toMap[TypeName, DataType]
                  if typeMap.isEmpty then
                    mi
                  else
                    val bounded = mi.bind(typeMap)
                    context.logTrace(s"Bind ${mi} with typeMap: ${typeMap} => ${bounded}")
                    bounded
                case _ =>
                  mi
            }
            .map { m =>
              context.logTrace(s"Resolved method ${baseType}.${methodName} => ${m}")
              m
            }
        end memberOf

        // Fall back along the widening chain when the method is not a member of the qualifier's
        // own type: an int also has the methods of a long, and numeric values (int, long, float,
        // real, double, decimal) consult the shared `numeric` type next, so common math functions
        // need only one definition, and every
        // lookup ends at the any type (with an unresolved qualifier this lookup has always
        // consulted the any type, so typing the qualifier must not narrow what could be
        // resolved before)
        val m: Option[MethodSymbolInfo] = memberOf(qualType)
          .orElse {
            if qualType == DataType.IntType then
              memberOf(DataType.LongType)
            else
              None
          }
          .orElse {
            if qualType.isNumeric then
              memberOf(DataType.GenericType(Name.typeName("numeric")))
            else
              None
          }
          .orElse {
            if qualType != DataType.AnyType then
              memberOf(DataType.AnyType)
            else
              None
          }

        if m.isEmpty then
          context.logTrace(s"Failed to find function `${methodName}` for ${qual}:${qual.dataType}")

        m
      case _ =>
        trace(s"Failed to find function definition for ${f}")
        None
    end match
  end findFunctionDef

  /**
    * True when the method is a `= native` definition without a compiler implementation. Such a def
    * describes a function provided by the target database engine (e.g. generated by `wvlet catalog
    * import`), so calls to it must stay as plain SQL function calls instead of being inlined and
    * evaluated at compile time
    */
  private def isEngineNative(m: MethodSymbolInfo): Boolean =
    m.body match
      case Some(n: NativeExpression) =>
        !NativeFunction.isImplemented(n.name)
      case _ =>
        false

  /**
    * True when the method declares a user-defined function: one that a host application registered,
    * or a script
    */
  private def isHostFunction(m: MethodSymbolInfo): Boolean =
    m.body match
      case Some(n: NativeExpression) =>
        n.isUserFunction
      case _ =>
        false

  /**
    * The script running a user-defined function declared with `= native '<path>'`, checked against
    * the process's [[UdfPolicy]]
    */
  private def scriptOf(name: String, m: MethodSymbolInfo, at: Expression)(using
      context: Context
  ): Option[UdfScript] =
    m.body match
      case Some(n: NativeExpression) if n.script.isDefined =>
        UdfPolicy.checkScriptsAllowed(name, SourceLocator.locationOf(at))
        val types =
          m.ft.args.map(_.dataType) ++ (
            m.ft.returnType match
              case s: DataType.SchemaType =>
                s.columnTypes.map(_.dataType)
              case t =>
                List(t)
          )
        types
          .find(t => !UdfPolicy.typeNames.contains(t.typeName.name))
          .foreach { t =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Script function ${name} can't take or return ${t.typeName}; use one of ${UdfPolicy
                    .typeNames
                    .mkString(", ")}",
                SourceLocator.locationOf(at)
              )
          }
        Some(
          UdfScript(
            context.dataFilePath(n.script.get),
            m.ft.args.map(a => DataType.NamedType(a.name, a.dataType)).toList
          )
        )
      case _ =>
        None

  /** The columns of a table function, whose declared return type is a row type */
  private def tableColumns(m: MethodSymbolInfo): Option[List[DataType.NamedType]] =
    m.ft.returnType match
      case s: DataType.SchemaType =>
        Some(s.columnTypes)
      case _ =>
        None

  /**
    * Check that a user-defined function may run here: on the Wvlet engine, in a process whose
    * [[UdfPolicy]] allows user code
    */
  private def checkHostFunction(name: String, at: Expression)(using context: Context): Unit =
    // A call compiled for another dialect stays a call: the runner places its statement on the
    // engine, and SqlGenerator refuses it for any other target
    UdfPolicy.checkEnabled(name)

  /** The arguments of a call of a user-defined function, in the order of its parameters */
  private def hostFunctionArgs(
      name: String,
      m: MethodSymbolInfo,
      args: List[FunctionArg],
      at: Expression
  )(using context: Context): List[Expression] =
    val params = m.ft.args.map(_.name).toList
    val bound  = bindArgs(args, params).toMap
    params.map { p =>
      bound.get(p) match
        case Some(List(arg)) =>
          arg.value
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Missing argument for parameter '${p}' of ${name}",
              SourceLocator.locationOf(at)
            )
    }

  /** Fail on a FILTER, DISTINCT, or ORDER BY of a call whose expansion would drop it */
  private def rejectDroppedModifiers(f: FunctionApply, name: String)(using Context): Unit =
    val dropped =
      if f.filter.isDefined then
        Some("FILTER")
      else if f.args.exists(_.isDistinct) then
        Some("DISTINCT")
      else if f.args.exists(_.orderBy.nonEmpty) then
        Some("ORDER BY")
      else
        None
    dropped.foreach { what =>
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${what} is not supported in the function ${name}",
          SourceLocator.locationOf(f)
        )
    }

  /** A call of a user-defined scalar function */
  private def hostFunctionCall(f: FunctionApply, m: MethodSymbolInfo)(using
      context: Context
  ): Expression =
    val name = m.name.name
    checkHostFunction(name, f)
    if tableColumns(m).isDefined then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${name} is a table function, which returns rows: call it with `apply ${name}(...)`",
          SourceLocator.locationOf(f)
        )
    if f.window.isDefined then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"User-defined function ${name} takes no window", SourceLocator.locationOf(f))
    rejectDroppedModifiers(f, name)
    UserFunctionCall(
      name,
      hostFunctionArgs(name, m, f.args, f),
      m.ft.returnType,
      f.span,
      scriptOf(name, m, f)
    )

  /**
    * Find a native (compile-time evaluated) function body for the given unresolved identifier name,
    * e.g. ulid_string
    */
  def findNativeFunction(context: Context, name: String): Option[NativeExpression] = context
    .findTermSymbolByName(name)
    // A symbol whose lazy completion is in progress (e.g., a self-referencing model) cannot be a
    // native function; skip it instead of re-forcing its completer
    .filterNot(_.isCompleting)
    .map(_.symbolInfo)
    .collect { case m: MethodSymbolInfo =>
      m.body
    }
    .flatten
    .collect {
      case n: NativeExpression if NativeFunction.isImplemented(n.name) =>
        n
    }

  /**
    * Expand a bare identifier that names a top-level, zero-argument def (e.g. `current_date`,
    * `uuid`) into the body of its dialect variant for the compile target. Name lookup is unchanged:
    * the caller runs this only on identifiers left unresolved after columns were tried, so a column
    * still shadows the def. Engine-native defs stay plain SQL references, and members of a type
    * (which need a receiver) are never expanded
    */
  def inlineBareFunction(id: Identifier)(using context: Context): Option[Expression] =
    findBareFunction(id).map(m => inlineFunctionBody(id, m, Nil))

  /** The def that [[inlineBareFunction]] expands the identifier into */
  def findBareFunction(id: Identifier)(using context: Context): Option[MethodSymbolInfo] =
    val symbolInfos = context
      .findAllSymbolsByName(id.toTermName)
      .filter(_ => TyperRules.enclosingParameterType(id.toTermName).isEmpty)
      // A symbol whose lazy completion is in progress cannot be expanded yet
      .filterNot(_.isCompleting)
      .map(_.symbolInfo)
    selectBareMethodVariant(symbolInfos, context).filter { m =>
      m.ft.args.isEmpty && m.body.isDefined && !isEngineNative(m) &&
      !m.owner.symbolInfo.isInstanceOf[TypeSymbolInfo]
    }

  /** The error of a query that the definitions it uses make too large to compile */
  def tooLarge(
      definition: String,
      at: SyntaxTreeNode,
      repeated: String = "the definitions it uses are"
  )(using Context): WvletLangException = StatusCode
    .INLINE_EXPANSION_LIMIT_EXCEEDED
    .newException(
      s"${definition} makes the query too large: ${repeated} repeated too many times",
      SourceLocator.locationOf(at)
    )

  /**
    * Inline the body of the function definition, substituting `this` and function arguments.
    * `activeFunctions` tracks the function symbols currently being inlined (innermost first) so
    * that recursive references are reported as user errors instead of looping forever.
    */
  def inlineFunctionBody(
      base: Expression,
      m: MethodSymbolInfo,
      resolvedArgs: List[(TermName, Expression)],
      activeFunctions: List[Symbol] = Nil
  )(using context: Context): Expression =
    if isEngineNative(m) then
      // An engine-native body must never be inlined (its NativeExpression has no compile-time
      // evaluation): keep the reference as written so it compiles to plain SQL. This also
      // covers the DotRef member paths that bypass resolveFunctionApply
      return base

    m.body.foreach(checkHiddenVals(_, m.name.name, m.ft.args.map(_.name.name).toSet, base))

    val fnSym = m.symbol
    if !fnSym.isNoSymbol && activeFunctions.exists(_ eq fnSym) then
      val cyclePath = (activeFunctions.reverse.map(_.name.name) :+ m.name.name).mkString(" -> ")
      throw StatusCode
        .RECURSIVE_FUNCTION_REFERENCE
        .newException(
          s"Recursive function reference detected: ${cyclePath}",
          SourceLocator.locationOf(base)
        )
    if activeFunctions.size >= maxInlineExpansionDepth then
      // A safety net distinct from RECURSIVE_FUNCTION_REFERENCE: the eq-based check above already
      // catches every cycle, so this only fires for a legitimately deep chain of distinct functions
      throw StatusCode
        .INLINE_EXPANSION_LIMIT_EXCEEDED
        .newException(
          s"Function inlining for ${m.name} exceeded the maximum depth ${maxInlineExpansionDepth}",
          SourceLocator.locationOf(base)
        )

    // sql"count(${this})", other than a definition that uses `this` in another way
    def countsThis(body: Expression): Boolean =
      body match
        case InterpolatedString(_, StringPart("count(", _) :: (_: This) :: rest, _, _, _, _) =>
          rest.forall {
            case s: StringPart =>
              s.value == ")"
            case _ =>
              false
          }
        case _ =>
          false

    lazy val callerQualifier =
      base match
        case d: DotRef =>
          inlineNestedCalls(d.qualifier, activeFunctions)
        case _ =>
          base

    def bind(definition: Expression, args: List[(TermName, Expression)]): Expression =
      val own = withOwnLambdas(definition)
      val e   =
        if LambdaNames.hasLambda(own) then
          val values   = args.map((name, arg) => name.name -> (() => LambdaNames.freeNames(arg)))
          val receiver =
            base match
              case _: DotRef =>
                List(LambdaNames.Receiver -> (() => LambdaNames.freeNames(callerQualifier)))
              case _ =>
                Nil
          own.transformUpExpression(
            LambdaNames.renaming((values ++ receiver).toMap, args.map(_._1.name).toSet)
          )
        else
          own
      val names = StructFields.nonReferences(e)
      e.transformUpExpression {
        case th: This =>
          base match
            case DotRef(c: ContextInputRef, _, _, _) if countsThis(e) =>
              // _.count counts rows, and v.count the values of v that aren't NULL
              Wildcard(c.span)
            case d: DotRef =>
              // Replace ${this} with ${qual} in DotRef(qual, method), inlined in the caller's frame
              callerQualifier
            case _ =>
              th
        case i: Identifier if !names.containsKey(i) =>
          // Replace function arguments to the resolved args
          args.find(_._1 == i.toTermName) match
            case Some((_, expr)) =>
              expr
            case None =>
              i
      }
    end bind

    // Parameters without an argument take their default values, which may read `this` and the
    // parameters before them
    val boundArgs =
      m.ft
        .args
        .foldLeft(resolvedArgs) { (args, param) =>
          m.argDefaults.get(param.name) match
            case Some(default) if !args.exists(_._1 == param.name) =>
              args :+ (param.name -> bind(default, args))
            case _ =>
              args
        }
    val newExpr: Expression =
      m.body match
        case Some(methodBody) =>
          // Substitute-first: bind `this` and the arguments, inlined in the caller's frame first so
          // that a call in an argument, e(d(x)) with e calling d, is not on the callee's path
          val callerArgs = boundArgs.map((name, arg) =>
            name -> inlineNestedCalls(arg, activeFunctions)
          )
          val substituted = bind(methodBody, callerArgs).transformUpExpression {
            // A template may apply a lambda argument, e.g. ${f(this[i], other[i])}: substitute
            // the call arguments for the lambda parameters (beta reduction), so that an engine
            // without lambda values (DuckDB) gets plain SQL
            case FunctionApply(l: LambdaExpr, args, None, None, None, _)
                if l.args.size == args.size && args.forall(_.isPlainArg) =>
              applyLambda(l, args.map(_.value))
          }
          // Then inline function calls nested in the body, with this function on the active path
          // so that self-referential or mutually recursive definitions are detected
          val nextActive =
            if fnSym.isNoSymbol then
              activeFunctions
            else
              fnSym :: activeFunctions
          inlineNestedCalls(
            Typer.applyFragments(substituted, nextActive, callerArgs.map(_._2), activeFunctions),
            nextActive
          )
        case None =>
          // If the function definition has no body expression, return the original expression
          base
    val call = FunctionApply(
      base,
      resolvedArgs.map((_, e) => FunctionArg(value = e, span = e.span)),
      window = None,
      span = base.span
    )
    if QueryLimits.growthByDefinitions.isTooLarge(call, newExpr) then
      throw tooLarge(s"Function ${m.name}", base)
    context.logTrace(s"Resolving ${base} => ${newExpr}: ${m.ft.returnType}")
    // The Typer casts the body to the declared type once the body is typed (declaredReturnCast), so
    // the body keeps its own type
    if !(newExpr eq base) && isCastableScalar(m.ft.returnType) &&
      m.body.exists(!_.isInstanceOf[InterpolatedString])
    then
      TypedExpression(newExpr, m.ft.returnType, newExpr.span)
    else
      // Always record the declared return type when it is known: the inlined SQL body itself
      // carries no type, and a chained method call on the result (e.g. a.distinct.sort) needs
      // the qualifier's type to resolve its next member. A generic return type with unbound
      // type parameters (e.g. array[K] of map.keys) is recorded too when its type symbol is
      // known, so a chained member call like m.keys.mk_string(',') can still find the member
      if !newExpr.tpe.isResolved then
        val rt = m.ft.returnType
        if rt.isResolved || lookupType(rt.typeName, context).isDefined then
          newExpr.tpe = rt
      newExpr

  end inlineFunctionBody

  /**
    * A definition reads the vals around it, so the parameter of a model that calls it can't have
    * the name of one: inlined into the model, the name would be the parameter
    */
  private def checkHiddenVals(
      body: Expression | Relation,
      name: String,
      params: Set[String],
      at: Expression | Relation
  )(using context: Context): Unit =
    def isVal(n: String): Boolean = context
      .findAllSymbolsByName(Name.termName(n))
      .exists(_.tree.isInstanceOf[ValDef])
    val hiddenVals =
      context
        .outersIterator
        // Not isModelDef, which would type the model again while its body is being typed
        .map(_.owner.tree)
        .collect { case m: ModelDef =>
          m.params.map(_.name.name)
        }
        .flatten
        .filter(n => !params.contains(n) && isVal(n))
        .toSet
    if hiddenVals.nonEmpty then
      val expressions =
        body match
          case e: Expression =>
            List(e)
          case r: Relation =>
            val b = List.newBuilder[Expression]
            r.traverse { case p: Relation =>
              b ++= p.childExpressions
            }
            b.result()
      expressions.foreach { e =>
        val names = StructFields.nonReferences(e)
        e.traverseExpressions {
          case i: Identifier if hiddenVals.contains(i.leafName) && !names.containsKey(i) =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"'${name}' reads the val '${i.leafName}', which is also the name of a parameter " +
                  "of the model that calls it. Use another name for one of them",
                SourceLocator.locationOf(at)
              )
        }
      }
  end checkHiddenVals

  /** Inline the function calls in `e`, with `activeFunctions` as the path of the inlining */
  private def inlineNestedCalls(e: Expression, activeFunctions: List[Symbol])(using
      context: Context
  ): Expression =
    // The receiver of a call comes first, as the method depends on its type. The call comes before
    // its base DotRef, which would inline the method's body without binding the arguments.
    // `lambdaParams` are the names that the enclosing lambdas bind
    val growth    = QueryLimits.growthByDefinitions
    val receivers = Receivers(AggregationResolver.isAggregationShorthand)
    def visit(e: Expression, lambdaParams: Set[String]): Expression =
      def visitChildren(x: Expression): Expression = x.mapChildExpressions(visit(_, lambdaParams))

      /** Inline the calls left in an inlined body, other than one that waits for the Typer */
      def visitInlined(x: Expression): Expression =
        x match
          case f: FunctionApply if takesUntypedLambda(f) =>
            f
          case _ =>
            visitChildren(x)

      def checked(call: Expression, inlined: Expression): Expression =
        if growth.isTooLarge(call, inlined) then
          throw tooLarge("The call of a function", call)
        inlined

      def withInlinedReceiver(d: DotRef): DotRef =
        val q = visit(d.qualifier, lambdaParams)
        if q eq d.qualifier then
          d
        else
          d.copy(qualifier = q)

      def inlineRef(ref: DotRef): Expression =
        findInlinableDef(ref, lambdaParams, receivers) match
          case Some(m: MethodSymbolInfo) =>
            val inlined = inlineFunctionBody(ref, m, Nil, activeFunctions)
            if inlined eq ref then
              ref
            else
              visitInlined(checked(ref, inlined))
          case _ =>
            ref

      def inlineCall(f: FunctionApply): Expression =
        val call =
          f.base match
            case d: DotRef =>
              val base = withInlinedReceiver(d)
              if base eq d then
                f
              else
                f.copy(base = base)
            case _ =>
              f
        val inlined =
          findInlinableDef(call, lambdaParams, receivers) match
            case Some(m: MethodSymbolInfo) =>
              inlineFunctionApply(call, m, activeFunctions)
            case _ =>
              call
        if inlined eq call then
          call.mapChildExpressions {
            case d: DotRef if d eq call.base =>
              inlineRef(d)
            case other =>
              visit(other, lambdaParams)
          }
        else
          visitInlined(checked(call, inlined))

      e match
        case l: LambdaExpr =>
          l.mapChildExpressions(visit(_, lambdaParams ++ l.args.map(_.leafName)))
        case d: DotRef =>
          inlineRef(withInlinedReceiver(d))
        case f: FunctionApply if takesUntypedLambda(f) =>
          // The Typer types the lambda by the list it is called with, so the call stays for its next
          // round, which continues from the path kept in the lambda
          val args = f
            .args
            .map { a =>
              a.value match
                case l: LambdaExpr =>
                  if l.inlinePath.isEmpty then
                    l.inlinePath = activeFunctions
                  a
                case _ =>
                  visit(a, lambdaParams) match
                    case fa: FunctionArg =>
                      fa
                    case _ =>
                      a
            }
          val base =
            f.base match
              case d: DotRef =>
                withInlinedReceiver(d)
              case other =>
                other
          if (base eq f.base) && args.lazyZip(f.args).forall(_ eq _) then
            f
          else
            f.copy(base = base, args = args)
        case f: FunctionApply =>
          inlineCall(f)
        case other =>
          visitChildren(other)
      end match
    end visit

    visit(e, Set.empty)

  end inlineNestedCalls

  /**
    * `e` with a copy of each lambda, as the Typer sets the types of its parameters in place, and
    * they differ between the calls of a def
    */
  private def withOwnLambdas(e: Expression): Expression = e.transformExpression {
    case l: LambdaExpr =>
      l.transformUpExpression {
        case i: Identifier =>
          StructFields.ownName(i)
        case own: LambdaExpr =>
          // The body of a def in a type is typed before it is called
          own.tpe = DataType.UnknownType
          own
      }
  }

  /** The defs that the call `f`, found in a part inlined from `enclosing`, comes from */
  def inlinePathOf(f: FunctionApply, enclosing: List[Symbol]): List[Symbol] = f
    .args
    .map(_.value)
    .collectFirst {
      case l: LambdaExpr if l.inlinePath.nonEmpty =>
        l.inlinePath
    }
    .getOrElse(enclosing)

  private def takesUntypedLambda(f: FunctionApply): Boolean = f
    .args
    .map(_.value)
    .exists {
      case l: LambdaExpr =>
        !isTyped(l)
      case _ =>
        false
    }

  /**
    * What one pass of the inlining found out about the receivers of calls. Every call of a chain
    * `a.b.c` asks about all of the chain before it, so a pass that forgets the answers takes time
    * quadratic in the chain's length
    */
  final class Receivers(isAggregation: Expression => Boolean):
    private val untypedLambdas = IdentityHashMap[Expression, Boolean]()
    private val aggregations   = IdentityHashMap[Expression, Boolean]()
    private val typedNodes     = IdentityHashMap[Expression, Boolean]()

    private def remember(answers: IdentityHashMap[Expression, Boolean], e: Expression)(
        answer: => Boolean
    ): Boolean =
      if answers.containsKey(e) then
        answers.get(e)
      else
        val a = answer
        answers.put(e, a)
        a

    private[FunctionInliner] def hasUntypedLambda(e: Expression): Boolean =
      remember(untypedLambdas, e) {
        e match
          case f: FunctionApply if takesUntypedLambda(f) =>
            true
          case _ =>
            e.children.exists(hasUntypedLambda)
      }

    private[FunctionInliner] def hasAggregation(e: Expression): Boolean =
      remember(aggregations, e) {
        e match
          case _: LambdaExpr | _: SubQueryExpression =>
            false
          case _ if isAggregation(e) =>
            true
          case f @ FunctionApply(d: DotRef, _, _, _, _, _) =>
            (d.qualifier :: f.args).exists(hasAggregation)
          case _ =>
            e.children.exists(hasAggregation)
      }

    private[FunctionInliner] def typedOnce(e: Expression)(typed: => Boolean): Boolean =
      remember(typedNodes, e)(typed)

  end Receivers

  /** Whether the Typer visited the lambda, which leaves parameters of unknown types unresolved */
  def isTyped(l: LambdaExpr): Boolean = l.tpe.isInstanceOf[FunctionType]

  /**
    * The def to inline for `call`, a [[FunctionApply]] or a member reference. A receiver inlined
    * from the body of a def has no types yet and is typed first, as the method of `any` would be
    * taken otherwise. Only the Typer types a receiver with a lambda or an aggregation such as
    * `x.avg`, so that call waits for its next round
    */
  def findInlinableDef(
      call: Expression,
      lambdaParams: Set[String],
      receivers: Receivers,
      bareMember: Boolean = false
  )(using context: Context): Option[MethodSymbolInfo] =
    val base =
      call match
        case f: FunctionApply =>
          f.base
        case other =>
          other
    base match
      case d: DotRef
          if !d.qualifier.dataType.isResolved || d.qualifier.dataType == DataType.AnyType =>
        if receivers.hasUntypedLambda(d.qualifier) ||
          lambdaParams.isEmpty && receivers.hasAggregation(d.qualifier)
        then
          None
        else
          typeReceiver(d.qualifier, lambdaParams, receivers)
          findFunctionDef(call, bareMember = bareMember)
      case _ =>
        findFunctionDef(call, bareMember = bareMember)

  /**
    * Types the nodes without a known type again, bottom-up. The names that the Typer visited stay
    * as they are, as the columns of the rows aren't in the scope here. Neither are the parameters
    * of the enclosing lambdas, so an expression that reads one keeps no type
    */
  private def typeReceiver(e: Expression, lambdaParams: Set[String], receivers: Receivers)(using
      context: Context
  ): Unit =
    def typed(e: Expression): Boolean =
      e match
        case _ if e.dataType.isResolved =>
          // The rule of an if reads the recorded types of its branches
          if !e.isTyped then
            TyperRules.typeExpr(e)
          true
        case i: Identifier =>
          i.isTyped ||
          !lambdaParams.contains(i.leafName) && {
            TyperRules.typeExpr(i)
            true
          }
        case _: LambdaExpr | _: SubQueryExpression =>
          true
        case _ =>
          receivers.typedOnce(e) {
            e.children.map(typed).forall(identity) && {
              val before = e.tpe
              TyperRules.typeExpr(e)
              before match
                case t: DataType if t != UnknownType && !e.dataType.isResolved =>
                  // A partial type, such as array[A] of an inlined method, finds its methods too
                  e.tpe = t
                case _ =>
              true
            }
          }
    typed(e)

  end typeReceiver

  /**
    * The body of a lambda with its parameters replaced by the given arguments. A parameter
    * reference is matched by the symbol the Typer bound to the parameter, so a nested lambda that
    * reuses a parameter name keeps its own binding; an untyped parameter is matched by name
    */
  private def applyLambda(lambda: LambdaExpr, args: List[Expression]): Expression =
    val bindings = lambda.args.zip(args)
    val body     =
      if LambdaNames.hasLambda(lambda.body) then
        // A nested lambda that reuses a parameter's name is told apart by its symbol
        val byName = lambda.args.filter(_.symbol.isNoSymbol).map(_.leafName).toSet
        lambda
          .body
          .transformUpExpression(
            LambdaNames.renaming(
              bindings
                .map((param, arg) => param.leafName -> (() => LambdaNames.freeNames(arg)))
                .toMap,
              byName
            )
          )
      else
        lambda.body
    body.transformUpExpression { case id: Identifier =>
      bindings
        .collectFirst {
          case (param, arg)
              if (!param.symbol.isNoSymbol && (id.symbol eq param.symbol)) ||
                (param.symbol.isNoSymbol && id.leafName == param.leafName) =>
            arg
        }
        .getOrElse(id)
    }

  /**
    * Inline a function application if a corresponding function definition is found; otherwise
    * return the FunctionApply unchanged
    */
  def resolveFunctionApply(
      f: FunctionApply,
      activeFunctions: List[Symbol],
      lambdaParams: Set[String],
      receivers: Receivers
  )(using context: Context): Expression =
    findInlinableDef(f, lambdaParams, receivers) match
      case Some(m: MethodSymbolInfo) =>
        inlineFunctionApply(f, m, activeFunctions)
      case _ =>
        f

  /**
    * Inline a function application with an already-selected method definition, binding the call
    * arguments to the definition's parameters. Used by [[resolveFunctionApply]] and by the
    * aggregation shorthand (AggregationResolver), which finds the definition through the array-type
    * member lookup instead of the qualifier's own type.
    */
  private[analyzer] def inlineFunctionApply(
      f: FunctionApply,
      m0: MethodSymbolInfo,
      activeFunctions: List[Symbol] = Nil
  )(using context: Context): Expression =
    m0 match
      case m: MethodSymbolInfo if isHostFunction(m) =>
        hostFunctionCall(f, m)
      case m: MethodSymbolInfo if isEngineNative(m) =>
        // Keep the call as written so it compiles to a plain SQL function call; the typing
        // rules assign the return type declared by the def to the FunctionApply node
        f
      case m: MethodSymbolInfo if f.args.exists(a => a.orderBy.nonEmpty || a.isDistinct) =>
        // A body has no place for an argument's ORDER BY or DISTINCT. DuckDB reads x.f(args
        // ORDER BY ...) as f(x, args ORDER BY ...), so call the function of the def's name there.
        // Other engines may name it otherwise (Trino's string_agg is array_join(array_agg(x)))
        val dbType = context.dbType
        if !(dbType == DBType.DuckDB || dbType == DBType.InMemory || dbType == DBType.Wvlet) then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"ORDER BY or DISTINCT in the arguments of ${m
                  .name
                  .name} has no translation to ${dbType}",
              SourceLocator.locationOf(f)
            )
        val call =
          f.base match
            case d: DotRef =>
              // DISTINCT applies to all arguments, and SQL writes it before the first
              val distinct = f.args.exists(_.isDistinct)
              val receiver = FunctionArg(
                None,
                d.qualifier,
                isDistinct = distinct,
                span = d.qualifier.span
              )
              FunctionApply(
                UnquotedIdentifier(d.name.leafName, d.span),
                receiver :: f.args.map(_.copy(isDistinct = false)),
                f.window,
                f.filter,
                f.columnAliases,
                f.span
              )
            case _ =>
              f
        call.withDataType(m.ft.returnType)
      case m: MethodSymbolInfo =>
        rejectDroppedModifiers(f, m.name.name)
        val functionArgTypes = m.ft.args
        val paramNames       = functionArgTypes.map(_.name)
        val varArgs          =
          functionArgTypes
            .collect {
              case a if a.dataType.isInstanceOf[VarArgType] =>
                a.name
            }
            .toSet
        // Mapping function arguments aligned to the function definition
        val resolvedArgs = bindArgs(f.args, paramNames, varArgs).map {
          case (name, List(arg)) if !varArgs.contains(name) =>
            name -> arg.value
          case (name, args) =>
            name -> ListExpr(args, args.head.span)
        }
        paramNames
          .find(p =>
            !resolvedArgs.exists(_._1 == p) && !m.argDefaults.contains(p) && !varArgs.contains(p)
          )
          .foreach { p =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Missing argument for parameter '${p}' of ${m.name}",
                SourceLocator.locationOf(f)
              )
          }

        val returnType = lambdaResultType(m.ft.returnType, f)

        // Resolve identifiers in the function body with the given function arguments
        val expr = inlineFunctionBody(f.base, m, resolvedArgs, activeFunctions)

        // A new node rather than withDataType: when the body is itself a call of another def,
        // that def's declared type must still apply to its own body
        // The cast of a windowed call goes around the window: cast(f(x) over (...) as T)
        val result =
          f.window match
            case Some(w) =>
              WindowApply(expr, w, None, expr.span)
            case None =>
              expr
        result match
          case t: TypedExpression if t.targetType == returnType =>
            t
          case _ if returnType == UnknownType =>
            // No declared type to hide the type of the body
            result
          case _ =>
            val isTemplate = m.body.exists(_.isInstanceOf[InterpolatedString])
            TypedExpression(result, returnType, expr.span, isTemplate)
    end match
  end inlineFunctionApply

  /** Functions that return an array of what their last argument, a lambda, returns */
  private val mappingFunctions = Set(
    "transform",
    "list_transform",
    "array_transform",
    "list_apply",
    "array_apply",
    "apply",
    "zip_with"
  )

  /**
    * The type of a call. `xs.transform(x -> x.upper)` is declared to return `array[any]`, but it is
    * an array of what the lambda returns, once that is known
    */
  def lambdaResultType(declared: DataType, f: FunctionApply): DataType =
    (declared, f.base, f.args.lastOption.map(_.value)) match
      case (DataType.ArrayType(DataType.AnyType), n: NameExpr, Some(l: LambdaExpr))
          if mappingFunctions(n.leafName) && l.body.dataType.isResolved =>
        DataType.ArrayType(l.body.dataType)
      case _ =>
        declared

  /**
    * The cast that makes an inlined def body return its declared type: `def f(...): int = expr`
    * means `(expr)::int`. None when the body's type is unknown or already the declared one, or when
    * either is not a scalar type that a cast converts (strings and their subtypes, `any`,
    * collections, `sql"..."` templates)
    */
  def declaredReturnCast(t: TypedExpression): Option[Cast] =
    val bodyType = t.child.dataType
    // An integer literal takes any integer type it fits: def page: long = 5 needs no cast
    val literalFits =
      t.child match
        case _: LongLiteral =>
          isInteger(t.targetType)
        case _ =>
          false
    // A function that the body calls may be a sql"..." template, whose result can differ from its
    // declared type: round on a decimal is declared to return a double, and returns a decimal
    def callsTemplate: Boolean =
      !t.isTemplate &&
        (t.targetType == DataType.DoubleType || t.targetType == DataType.FloatType) &&
        (t.child :: t.child.collectSubExpressions).exists(_.isInstanceOf[InterpolatedString])
    Option.when(
      !literalFits && isCastableScalar(bodyType) && isCastableScalar(t.targetType) &&
        (bodyType != t.targetType || callsTemplate)
    )(Cast(t.child, t.targetType, span = t.span))

  private def isInteger(dt: DataType): Boolean =
    dt match
      case DataType.ByteType | DataType.ShortType | DataType.IntType | DataType.LongType =>
        true
      case _ =>
        false

  private def isCastableScalar(dt: DataType): Boolean =
    dt match
      case DataType.BooleanType | DataType.ByteType | DataType.ShortType | DataType.IntType |
          DataType.LongType | DataType.FloatType | DataType.RealType | DataType.DoubleType |
          DataType.StringType | DataType.DateType =>
        true
      case d: DataType.DecimalType =>
        d.isResolved
      case _: DataType.TimestampType =>
        true
      case _ =>
        false

  /** True if a definition of this name is in scope, which shadows a built-in operator */
  def isDefinedInScope(name: String)(using context: Context): Boolean =
    lookupType(Name.termName(name), context).isDefined

  /**
    * The definition of a partial query for the compile target: the variant scoped to the most
    * specific context of [[DBType.dialectContextChain]], else the one for every engine. As for
    * functions, a target that checks function names ([[DBType.checksFunctionNames]]) rejects a
    * fragment only other engines define, and other targets take its first variant
    */
  private def partialQueryVariant(info: PartialQuerySymbolInfo, p: PartialQueryApply)(using
      context: Context
  ): PartialQuerySymbolInfo =
    val best = info.variants.maxBy(v => contextScore(v.contextNames, context))
    if context.dbType.checksFunctionNames && contextScore(best.contextNames, context) == 0 then
      throw StatusCode
        .PARTIAL_QUERY_NOT_FOUND
        .newException(
          s"Partial query '${info.name}' is defined only for ${info
              .variants
              .flatMap(_.contextNames)
              .distinct
              .mkString(", ")}",
          SourceLocator.locationOf(p)
        )
    best

  /**
    * The definition of a partial query for the compile target. Files may each define the variants
    * of some engines. In a session the last definition replaces the others
    */
  private def partialQueryOf(name: Name, context: Context): Option[Symbol] =
    def bestScore(s: Symbol): Int =
      s.symbolInfo match
        case q: PartialQuerySymbolInfo =>
          q.variants.map(v => contextScore(v.contextNames, context)).max
        case _ =>
          0
    context.findAllSymbolsByName(name) match
      case all @ (first :: _)
          if first.tree.isInstanceOf[PartialQueryDef] &&
            !context.visibleDefinitions(name).exists(_.isOfSession) =>
        // By the tree, as the symbolInfo of a model would type its body here
        val candidates  = all.filter(_.tree.isInstanceOf[PartialQueryDef])
        val best        = candidates.maxBy(bestScore)
        val isBestOfAll = candidates.count(bestScore(_) == bestScore(best)) == 1
        if candidates.size > 1 && (isBestOfAll || (best ne first)) then
          Some(best)
        else
          // Warns when the first of several definitions is used only for its place
          lookupType(name, context)
      case _ =>
        lookupType(name, context)

  /**
    * Inline the body of the partial query referenced by the given PartialQueryApply.
    * `activeQueries` tracks the partial-query symbols currently being inlined (innermost first) so
    * that recursive references are reported as user errors instead of looping forever.
    */
  def resolvePartialQuery(
      p: PartialQueryApply,
      activeQueries: List[Symbol] = Nil,
      applied: QueryLimits.PartialQueries = QueryLimits.partialQueries
  )(using context: Context): Relation =
    val partialQueryName = Name.termName(p.partialQueryRef.leafName)
    if applied.isTooMany() then
      throw tooLarge(s"Partial query ${partialQueryName}", p)
    partialQueryOf(partialQueryName, context) match
      case Some(sym) =>
        sym.symbolInfo match
          case info: PartialQuerySymbolInfo =>
            val pqInfo = partialQueryVariant(info, p)
            if activeQueries.exists(_ eq sym) then
              val cyclePath = (activeQueries.reverse.map(_.name.name) :+ partialQueryName.name)
                .mkString(" -> ")
              throw StatusCode
                .RECURSIVE_PARTIAL_QUERY_REFERENCE
                .newException(
                  s"Recursive partial query reference detected: ${cyclePath}",
                  SourceLocator.locationOf(p)
                )
            if activeQueries.size >= maxInlineExpansionDepth then
              // A safety net distinct from RECURSIVE_PARTIAL_QUERY_REFERENCE: the eq-based check
              // above already catches every cycle, so this only fires for a legitimately deep
              // chain of distinct partial queries
              throw StatusCode
                .INLINE_EXPANSION_LIMIT_EXCEEDED
                .newException(
                  s"Partial query inlining for ${partialQueryName} exceeded the maximum depth ${maxInlineExpansionDepth}",
                  SourceLocator.locationOf(p)
                )

            // Check for argument count mismatch
            if pqInfo.params.length != p.args.length then
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"Partial query '${partialQueryName}' expects ${pqInfo
                      .params
                      .length} arguments, but ${p.args.length} were provided",
                  SourceLocator.locationOf(p)
                )

            // Inline the partial query body
            val body = pqInfo.body
            checkHiddenVals(body, partialQueryName.name, pqInfo.params.map(_.name.name).toSet, p)

            // Substitute parameters if any. Arguments were already resolved in the caller's
            // frame by the bottom-up traversal, so substitute-first keeps caller-side scoping
            val substitutedBody =
              if pqInfo.params.nonEmpty then
                substituteParams(
                  p,
                  body,
                  pqInfo.params,
                  // The operators of a def's body aren't typed yet, and keep the type first read
                  if activeQueries.isEmpty then
                    p.child.relationType
                  else
                    DataType.EmptyRelationType
                )
              else
                body

            // Replace EmptyRelation in the body with the input relation
            val inlinedBody = inlinePartialQueryBody(p.child, substitutedBody)

            // Inline partial queries nested in the body, with this partial query on the active
            // path so that self-referential or mutually recursive definitions are detected
            inlinedBody
              .transformUp { case np: PartialQueryApply =>
                resolvePartialQuery(np, sym :: activeQueries, applied)
              }
              .asInstanceOf[Relation]
          case si =>
            tableFunction(p, si).getOrElse {
              throw StatusCode
                .PARTIAL_QUERY_NOT_FOUND
                .newException(
                  s"'${partialQueryName}' is not a partial query definition${aliasHint(p)}",
                  SourceLocator.locationOf(p)
                )
            }
      case None if BuiltinPartialQueries.names.contains(partialQueryName.name) =>
        val d = BuiltinPartialQueries.find(partialQueryName.name).get
        if d.params.length != p.args.length then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${partialQueryName} takes ${d.params.length} arguments " +
                s"(${d.params.map(_.name).mkString(", ")}), but ${p.args.length} were provided",
              SourceLocator.locationOf(p)
            )
        inlinePartialQueryBody(
          p.child,
          substituteParams(p, d.body, d.params, DataType.EmptyRelationType)
        )
      case None if partialQueryName.name == ConnectedComponents.name =>
        def column(e: Expression): Option[Expression] =
          e match
            case a: FunctionArg if a.name.isEmpty =>
              Some(a.value)
            case _: FunctionArg =>
              None
            case other =>
              Some(other)
        p.args.map(column) match
          case List(Some(src), Some(dst)) =>
            ConnectedComponents(p.child, src, dst, p.span)
          case _ =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                "connected_components takes two columns, the endpoints of each edge: " +
                  "connected_components(src, dst)",
                SourceLocator.locationOf(p)
              )
      case None if partialQueryName.name == Reachable.name =>
        reachable(p)
      case None if partialQueryName.name == TextSearch.name =>
        textSearch(p)
      case None if partialQueryName.name == Nearest.name =>
        nearest(p)
      case None =>
        val hint =
          // Wvlet has no union keyword, so `q1 union { q2 }` is parsed as a partial query
          if partialQueryName.name.equalsIgnoreCase("union") then
            ". Wvlet has no union operator: use concat { ... } (UNION ALL), and add dedup for UNION"
          else
            val similar = KnownMistakes
              .wvletWordFor(partialQueryName.name, startsStatement = false)
              .map(w => s". Did you mean '${w}'?")
              .getOrElse("")
            s"${aliasHint(p)}${similar}"
        throw StatusCode
          .PARTIAL_QUERY_NOT_FOUND
          .newException(
            s"Partial query '${partialQueryName}' is not found${hint}",
            SourceLocator.locationOf(p)
          )
    end match
  end resolvePartialQuery

  /**
    * `apply f(args)` of a function returning a row type, as a [[UserTableFunctionApply]]; None when
    * `si` declares no such function
    */
  private def tableFunction(p: PartialQueryApply, si: SymbolInfo)(using
      context: Context
  ): Option[Relation] =
    val args = p
      .args
      .map {
        case a: FunctionArg =>
          a
        case e =>
          FunctionArg(None, e, span = e.span)
      }
    selectMethodVariant(List(si), args, context).flatMap { m =>
      tableColumns(m).map { columns =>
        val name = m.name.name
        if !isHostFunction(m) then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Only a user-defined table function (registered by a host application, or a " +
                s"script) can be applied: ${name}",
              SourceLocator.locationOf(p)
            )
        checkHostFunction(name, p.partialQueryRef)
        UserTableFunctionApply(
          p.child,
          name,
          hostFunctionArgs(name, m, args, p.partialQueryRef),
          columns,
          p.span,
          scriptOf(name, m, p.partialQueryRef)
        )
      }
    }

  end tableFunction

  /**
    * `reachable(src, dst)` or `reachable(src, dst, max_depth = n)` as a [[Reachable]] relation,
    * where n is a positive integer literal
    */
  private def reachable(p: PartialQueryApply)(using ctx: Context): Relation =
    def error(msg: String) = StatusCode
      .INVALID_ARGUMENT
      .newException(msg, SourceLocator.locationOf(p))
    val usage = s"${Reachable.name}(src, dst [, ${Reachable.maxDepthArg} = n])"
    val args  = p
      .args
      .map {
        case a: FunctionArg =>
          a.bindTo(List(Name.termName(Reachable.maxDepthArg)))
        case other =>
          other
      }
    val (named, positional) = args.partition {
      case a: FunctionArg =>
        a.name.isDefined
      case _ =>
        false
    }
    val columns = positional.map {
      case a: FunctionArg =>
        a.value
      case other =>
        other
    }
    var maxDepth: Option[Long] = None
    named.foreach {
      case a: FunctionArg if a.name.exists(_.name == Reachable.maxDepthArg) =>
        a.value match
          case l: LongLiteral if l.value > 0 =>
            maxDepth = Some(l.value)
          case _ =>
            throw error(s"${Reachable.maxDepthArg} must be a positive integer: ${usage}")
      case a: FunctionArg =>
        throw error(s"${Reachable.name} has no argument ${a.name.get.name}: ${usage}")
      case _ =>
        ()
    }
    columns match
      case List(src, dst) =>
        Reachable(p.child, src, dst, maxDepth, None, p.span)
      case _ =>
        throw error(
          s"${Reachable.name} takes two columns, the start and end of each edge: ${usage}"
        )

  end reachable

  /** `nearest(column, query, k)` or `nearest(column, query, k, metric = 'name')` */
  private def nearest(p: PartialQueryApply)(using ctx: Context): Relation =
    def error(msg: String) = StatusCode
      .INVALID_ARGUMENT
      .newException(msg, SourceLocator.locationOf(p))
    val usage =
      s"${Nearest.name}(column, [0.1, 0.2, ...], k [, ${Nearest.metricArg} = 'cosine'] " +
        s"[, ${Nearest.effortArg} = 0.2] [, ${Nearest.exactArg} = true])"
    var metric                 = NearestMetric.Cosine
    var effort: Option[Double] = None
    var exact                  = false
    val positional             = p
      .args
      .map {
        // No argument can be a comparison, so `x = v` names one
        case a: FunctionArg =>
          a.bindTo(a.paramName.toList)
        case other =>
          other
      }
      .flatMap {
        case a: FunctionArg if a.name.exists(_.name == Nearest.metricArg) =>
          val names = NearestMetric.values.map(m => s"'${m.name}'").mkString(", ")
          metric =
            a.value match
              case s: StringLiteral =>
                NearestMetric
                  .of(s.unquotedValue)
                  .getOrElse(
                    throw error(
                      s"Unknown ${Nearest.metricArg} '${s.unquotedValue}' of ${Nearest
                          .name}: use one of ${names}"
                    )
                  )
              case _ =>
                throw error(s"${Nearest.metricArg} must be one of ${names}: ${usage}")
          None
        case a: FunctionArg if a.name.exists(_.name == Nearest.effortArg) =>
          val share =
            a.value match
              case d: DoubleLiteral =>
                d.value
              case d: DecimalLiteral =>
                d.value.toDouble
              case l: LongLiteral =>
                l.value.toDouble
              case _ =>
                Double.NaN
          if !(share > 0 && share <= 1) then
            throw error(
              s"${Nearest
                  .effortArg} must be a number above 0 and up to 1, the part of the vector " +
                s"index to search: ${usage}"
            )
          effort = Some(share)
          None
        case a: FunctionArg if a.name.exists(_.name == Nearest.exactArg) =>
          exact =
            a.value match
              case _: TrueLiteral =>
                true
              case _: FalseLiteral =>
                false
              case _ =>
                throw error(s"${Nearest.exactArg} must be true or false: ${usage}")
          None
        case a: FunctionArg if a.name.isDefined =>
          throw error(s"${Nearest.name} has no argument ${a.name.get.name}: ${usage}")
        case a: FunctionArg =>
          Some(a.value)
        case other =>
          Some(other)
      }
    positional match
      case List(column, query, k) =>
        k match
          case l: LongLiteral if l.value <= 0 =>
            throw error(s"${Nearest.name} returns at least one row, not ${l.value}: ${usage}")
          case _ =>
            Nearest(p.child, column, query, k, metric, effort, exact, p.span)
      case _ =>
        throw error(
          s"${Nearest.name} takes a vector column, a query vector, and the number of rows: ${usage}"
        )

  end nearest

  /**
    * `search(query, column, ...)` or `search(query, column, ..., tokenizer = 'name')` as a
    * [[TextSearch]] relation
    */
  private def textSearch(p: PartialQueryApply)(using ctx: Context): Relation =
    def error(msg: String) = StatusCode
      .INVALID_ARGUMENT
      .newException(msg, SourceLocator.locationOf(p))
    val usage =
      s"${TextSearch.name}('words to find', column, ... [, ${TextSearch.tokenizerArg} = 'words'])"
    var analyzer   = TextAnalyzer.default
    val positional = p
      .args
      .map {
        // `x = v` can't be a text to search, so it names an argument
        case a: FunctionArg =>
          a.bindTo(a.paramName.toList)
        case other =>
          other
      }
      .flatMap {
        case a: FunctionArg if a.name.exists(_.name == TextSearch.tokenizerArg) =>
          a.value match
            case s: StringLiteral =>
              analyzer = atLocation(p)(TextAnalyzer.of(s.unquotedValue))
            case _ =>
              throw error(s"${TextSearch.tokenizerArg} must be a string literal: ${usage}")
          None
        case a: FunctionArg if a.name.isDefined =>
          throw error(s"${TextSearch.name} has no argument ${a.name.get.name}: ${usage}")
        case a: FunctionArg =>
          Some(a.value)
        case other =>
          Some(other)
      }
    positional match
      case query :: columns if columns.nonEmpty =>
        val fieldNames = searchFieldNames(p.child, columns)
        val search     = TextSearch(p.child, query, columns, fieldNames, analyzer, p.span)
        val names      = fieldNames.map(_.toLowerCase)
        names
          .diff(names.distinct)
          .headOption
          .foreach { n =>
            throw error(s"${TextSearch.name} takes the column ${n} twice")
          }
        query match
          case s: StringLiteral =>
            // A malformed query fails at compile time
            atLocation(p)(SearchQuery.parse(s.unquotedValue, search.fieldNames, analyzer))
          case _ =>
        search
      case _ =>
        throw error(s"${TextSearch.name} takes a query and the text columns to search: ${usage}")

  end textSearch

  /**
    * The names of searched columns in the query: `title` for the column `title`, `d.title`, or
    * `title.lower`, and `column2` for another expression at the second place
    */
  private def searchFieldNames(child: Relation, columns: List[Expression]): List[String] =
    val texts =
      child
        .relationType
        .fields
        .collect {
          case f if f.dataType == DataType.StringType =>
            f.name.name.toLowerCase
        }
        .toSet
    // A method without arguments is a DotRef, as a qualified column is
    def nameOf(n: NameExpr): String =
      n match
        case DotRef(q: NameExpr, _, _, _) if texts.contains(nameOf(q).toLowerCase) =>
          nameOf(q)
        case _ =>
          n.leafName
    columns
      .zipWithIndex
      .map {
        case (n: NameExpr, _) =>
          nameOf(n)
        case (_, i) =>
          s"column${i + 1}"
      }

  /** Runs body, whose errors are at p */
  private def atLocation[A](p: PartialQueryApply)(body: => A)(using Context): A =
    try
      body
    catch
      case e: WvletLangException =>
        throw e.statusCode.newException(e.message, SourceLocator.locationOf(p))

  /**
    * A SQL-style implicit alias (`select c1 total`) is parsed as a partial query application, since
    * Wvlet requires `as` to name a column. When the name follows an operator taking a column list
    * (select, select distinct, add, add to left, agg), return a hint suggesting the alias forms.
    */
  private def aliasHint(p: PartialQueryApply): String =
    val endsWithColumnList =
      p.child match
        case _: Project | _: Distinct | _: AddColumnsToRelation | _: PrependColumnsToRelation |
            _: Agg =>
          true
        case _ =>
          false
    if p.args.isEmpty && endsWithColumnList then
      val name = p.partialQueryRef.leafName
      s". To name a column, write `<expr> as ${name}` or `${name} = <expr>` " +
        "(Wvlet has no implicit column aliases), or add a comma if it is another column"
    else
      ""

  /**
    * Replace EmptyRelation nodes in the partial query body with the input relation.
    */
  private def inlinePartialQueryBody(input: Relation, body: Relation): Relation = body
    .transformUp { case e: EmptyRelation =>
      input
    }
    .asInstanceOf[Relation]

  /**
    * Assign the arguments of a call to the parameters of its definition. A positional argument
    * takes the first parameter that has no argument yet and that no later argument names after a
    * named one; a variable-length parameter takes the rest of the arguments.
    */
  private def bindArgs(
      args: List[FunctionArg],
      params: Seq[TermName],
      varArgs: Set[TermName] = Set.empty
  )(using context: Context): List[(TermName, List[FunctionArg])] =
    def fail(message: String, arg: FunctionArg): Nothing =
      throw StatusCode.SYNTAX_ERROR.newException(message, SourceLocator.locationOf(arg))

    @annotation.tailrec
    def loop(
        rest: List[FunctionArg],
        bound: List[(TermName, List[FunctionArg])],
        afterNamed: Boolean
    ): List[(TermName, List[FunctionArg])] =
      rest match
        case Nil =>
          bound.reverse
        case arg :: tail =>
          val taken = bound.map(_._1).toSet
          val param =
            arg.name match
              case Some(n) =>
                if !params.contains(n) then
                  fail(s"Unknown argument name: ${n}", arg)
                if taken.contains(n) then
                  fail(s"Duplicate argument for parameter '${n}'", arg)
                n
              case None =>
                val named =
                  if afterNamed then
                    rest.flatMap(_.name).toSet
                  else
                    Set.empty[TermName]
                params
                  .find(p => !taken.contains(p) && !named.contains(p))
                  .getOrElse(fail("Too many arguments", arg))
          if varArgs.contains(param) then
            // The list ends at the next named argument
            val (more, others) = tail.span(_.name.isEmpty)
            loop(others, (param -> (arg :: more).map(_.withoutName)) :: bound, true)
          else
            loop(tail, (param -> List(arg.withoutName)) :: bound, afterNamed || arg.name.isDefined)

    loop(args.map(_.bindTo(params)), Nil, false)

  end bindArgs

  /**
    * Substitute parameter references in the partial query body with actual argument values.
    */
  private def substituteParams(
      p: PartialQueryApply,
      body: Relation,
      params: List[DefArg],
      input: RelationType
  )(using context: Context): Relation =
    // Create a mapping from parameter names to argument values
    val paramNames = params.map(_.name)
    val paramMap   =
      bindArgs(
        p.args
          .map {
            case f: FunctionArg =>
              f
            case e =>
              FunctionArg(None, e, span = e.span)
          },
        paramNames
      ).map((name, args) => name -> args.head).toMap
    // The caller checked the number of arguments
    paramNames
      .find(!paramMap.contains(_))
      .foreach { p =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Missing argument for parameter '${p}'")
      }

    ArgumentTypeCheck.report(
      p.partialQueryRef.leafName,
      params.map(param => param -> paramMap(param.name)),
      input
    )

    // Replace identifier references to parameters with their argument values
    body
      .transformUpExpressions(
        LambdaNames.renaming(
          paramMap.map((name, arg) => name.name -> (() => LambdaNames.freeNames(arg))).toMap,
          paramNames.map(_.name).toSet
        )
      )
      .transformUpExpressions {
        case i: Identifier if paramMap.contains(Name.termName(i.leafName)) =>
          paramMap(Name.termName(i.leafName))
      }
      .asInstanceOf[Relation]

  end substituteParams

end FunctionInliner
