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

import wvlet.lang.api.LinePosition
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler
import wvlet.lang.compiler.SourceFile.NoSourceFile
import wvlet.lang.compiler.analyzer.DependencyDAG
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.plan.Command
import wvlet.lang.model.plan.DCL
import wvlet.lang.model.plan.DDL
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.ExtendDef
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.ForLoop
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.NamedRelation
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.PartialQueryDef
import wvlet.lang.model.plan.Query
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.SelectAsAlias
import wvlet.lang.model.plan.TableFunctionCall
import wvlet.lang.model.plan.TableRef
import wvlet.lang.model.plan.TopLevelFunctionDef
import wvlet.lang.model.plan.TransactionBlock
import wvlet.lang.model.plan.TypeDef
import wvlet.lang.model.plan.Update
import wvlet.lang.stdlib.StdLib
import wvlet.uni.log.LogSupport

/**
  * Represents a unit for compilation (= source file) and records intermediate data (e.g., plan
  * trees) for the source file
  * @param sourceFile
  * @param isHostFunctions
  *   the declarations of functions a host application registered on its session, whose `= native`
  *   bodies are user-defined functions rather than compiler or target-database functions
  */
case class CompilationUnit(
    sourceFile: SourceFile,
    isPreset: Boolean = false,
    isHostFunctions: Boolean = false
) extends LogSupport
    with Ordered[CompilationUnit]:

  export sourceFile.isSQL
  export sourceFile.isWv
  export sourceFile.relativeFilePath
  export sourceFile.fileName

  /**
    * Compile the statements without a syntax error, and keep the errors in [[syntaxErrors]]. For
    * editors only: such a unit must not run
    */
  var keepsIntactStatements: Boolean = false

  /** The syntax errors of a unit that keeps its intact statements */
  var syntaxErrors: List[WvletLangException] = Nil

  /**
    * The position of this unit among the statements of its session, set by
    * [[Compiler.compileStatement]]. A later statement's definition of a name replaces an earlier
    * one's. None for a file
    */
  private[compiler] var sessionOrder: Option[Long] = None

  // Untyped plan tree
  var unresolvedPlan: LogicalPlan = LogicalPlan.empty

  /**
    * The SQL dialect to compile this unit for instead of the active catalog's, e.g. the wvlet
    * engine's dialect for a statement that spans connectors. Set before compiling the unit
    */
  var dbTypeOverride: Option[DBType] = None

  // Cached after parsing; symbol lookup reads this on a hot path
  private var cachedPackageName: String = null

  /**
    * The package this unit belongs to, or an empty string when the unit has no package declaration
    * (the shared default package)
    */
  def packageName: String =
    if cachedPackageName != null then
      cachedPackageName
    else
      unresolvedPlan match
        case p: wvlet.lang.model.plan.PackageDef =>
          val name =
            if p.name.nonEmpty then
              p.name.fullName
            else
              ""
          cachedPackageName = name
          name
        case _ =>
          // The unit is not parsed yet, so do not cache
          ""

  // The last answer of hasDefinitions, with the plan it is of
  private var cachedDefinitions: Option[(LogicalPlan, Boolean)] = None

  /**
    * Whether the unit defines a type, a model, or a flow, which other units may use. Every
    * compilation asks this of every unit, the standard library's too, so the answer is kept until
    * the unit has another plan
    */
  private[compiler] def hasDefinitions: Boolean =
    val plan = unresolvedPlan
    cachedDefinitions match
      case Some((p, found)) if p eq plan =>
        found
      case _ =>
        var found = false
        plan.traverse {
          case _: TypeDef | _: ModelDef =>
            found = true
          case _: FlowDef =>
            // Flow definitions must remain compilable so they can be run by name
            // (run flow <name> statements or the wvlet flow CLI)
            found = true
        }
        cachedDefinitions = Some((plan, found))
        found

  /**
    * Whether later statements of a session may refer to something in this unit: a definition, an
    * import, or a result named with `select as`. Only statements known to leave no name count as
    * such, so a new kind of statement is kept until it is added here
    */
  def leavesNames: Boolean =
    def leaves(plan: LogicalPlan): Boolean =
      plan match
        case p: PackageDef =>
          p.name.nonEmpty || p.statements.exists(leaves)
        case t: TransactionBlock =>
          t.body.exists(leaves)
        case f: ForLoop =>
          f.body.exists(leaves)
        case _: Query | _: Update | _: Command | _: DDL | _: DCL =>
          var named = false
          plan.traverse { case _: SelectAsAlias =>
            named = true
          }
          named
        case _ =>
          true
    // A unit that failed to parse has no plan
    unresolvedPlan.nonEmpty && leaves(unresolvedPlan)

  /**
    * Whether the unit defines something whose body reads the newest definitions of the names in it
    */
  private[compiler] def definesBodies: Boolean =
    var found = false
    unresolvedPlan.traverse {
      case _: ModelDef | _: TypeDef | _: ExtendDef | _: FlowDef | _: TopLevelFunctionDef |
          _: PartialQueryDef =>
        found = true
    }
    found

  /**
    * The names this unit defines, when they are models and named results only, so that the unit has
    * no use once each of them is defined again. Functions and types of one name add up instead:
    * each may be for another engine or other arguments
    */
  private[compiler] def replaceableNames: Set[Name] =
    def isReplaceable(plan: LogicalPlan): Boolean =
      plan match
        case p: PackageDef =>
          p.statements.forall(isReplaceable)
        case _: ModelDef | _: Query =>
          true
        case _ =>
          false
    if isReplaceable(unresolvedPlan) then
      knownSymbols.filterNot(_.tree.isInstanceOf[Query]).map(_.name).toSet
    else
      Set.empty

  /** The names that `select as` gives to results in this parsed unit */
  private[compiler] def namedResults: Set[Name] =
    val names = Set.newBuilder[Name]
    unresolvedPlan.traverse { case s: SelectAsAlias =>
      names += s.target.toTermName
    }
    names.result()

  // The last answer of readRelations, with the plan it is of
  private var cachedReadRelations: Option[(LogicalPlan, Set[Name])] = None

  /** The names of the relations that the text reads, also in subqueries and definitions */
  private[compiler] def readRelations: Set[Name] =
    val plan = unresolvedPlan
    cachedReadRelations match
      case Some((p, names)) if p eq plan =>
        names
      case _ =>
        val found                          = Set.newBuilder[Name]
        def visit(n: SyntaxTreeNode): Unit =
          n match
            case r: TableRef =>
              found += Name.termName(r.name.leafName)
            case r: TableFunctionCall =>
              found += Name.termName(r.name.leafName)
            case _ =>
          n.childNodes.foreach(visit)
        visit(plan)
        val names = found.result()
        cachedReadRelations = Some((plan, names))
        names

  // The last names of this unit, with the plan they are of
  private var cachedNames: Option[(LogicalPlan, UnitNames)] = None

  /** The names in the text of this parsed unit, kept until the unit has another plan */
  private[compiler] def names: UnitNames =
    val plan = unresolvedPlan
    cachedNames match
      case Some((p, n)) if p eq plan =>
        n
      case _ =>
        val n = UnitNames.of(sourceFile.fileName, sourceFile.getContentAsString)
        cachedNames = Some((plan, n))
        n

  /**
    * Whether the types of this unit may come from remote files, which change without the source
    * file: such a unit is compiled again for each query
    */
  private[compiler] var isTypedWithRemoteFiles: Boolean = false

  /** The project's variables that this unit was compiled with, if it may read one */
  private[compiler] var compiledVariables: Option[ProjectVariables] = None

  // Columns of the tables this unit's earlier statements save, set by the typer
  var savedTableTypes: Map[String, wvlet.lang.model.DataType.SchemaType] = Map.empty

  // Fully-typed plan tree
  var resolvedPlan: LogicalPlan        = LogicalPlan.empty
  var modelDependencies: DependencyDAG = DependencyDAG.empty
  var executionPlan: ExecutionPlan     = ExecutionPlan.empty

  var knownSymbols: List[Symbol] = List.empty

  var lastError: Option[Throwable] = None

  // Type errors collected by the Typer phase (reported as diagnostics, not compile failures)
  var typerErrors: List[wvlet.lang.compiler.typer.TyperError] = Nil

  private var finishedPhases: Set[String]  = Set.empty
  private var lastCompiledAt: Option[Long] = None

  def isEmpty: Boolean  = this eq CompilationUnit.empty
  def isFailed: Boolean = lastError.isDefined

  def isFinished(phase: Phase): Boolean = finishedPhases.contains(phase.name)
  def setFinished(phase: Phase): Unit   =
    finishedPhases += phase.name
    lastCompiledAt = Some(System.currentTimeMillis())

  def setFailed(e: Throwable): Unit =
    lastError = Some(e)
    lastCompiledAt = Some(System.currentTimeMillis())

  /** Whether the file changed since it was compiled, also to an older one that was moved here */
  def needsRecompile: Boolean = lastCompiledAt.isDefined && sourceFile.isChanged

  def reload(): CompilationUnit =
    sourceFile.reload()
    finishedPhases = Set.empty
    lastError = None
    lastCompiledAt = None
    // Reset all state derived from the previous compilation. In particular, knownSymbols
    // accumulates via enter(), so keeping it would duplicate symbols across incremental
    // compilation runs
    unresolvedPlan = LogicalPlan.empty
    syntaxErrors = Nil
    resolvedPlan = LogicalPlan.empty
    modelDependencies = DependencyDAG.empty
    executionPlan = ExecutionPlan.empty
    knownSymbols = List.empty
    firstSymbolId = None
    typerErrors = Nil
    // The unit will be re-parsed, so the package declaration may change
    cachedPackageName = null
    cachedDefinitions = None
    cachedNames = None
    cachedReadRelations = None
    isTypedWithRemoteFiles = false
    compiledVariables = None
    this

  def text(span: Span): String =
    // Extract the text in the span range
    sourceFile.getContent.slice(span.start, span.end).mkString

  /**
    * Record a top-level symbol of this unit. Use [[Context.enterGlobalSymbol]] instead when a
    * Context is available, so the symbol is also registered to the global symbol index
    */
  private[compiler] def enter(symbol: Symbol): Unit =
    knownSymbols = symbol :: knownSymbols
    firstSymbolId = firstSymbolId.orElse(Some(symbol.id))

  // The first symbol of the present text, which may have been typed several times
  private var firstSymbolId: Option[Int] = None

  /** Whether the symbol, of this unit, was made from the text the unit has now */
  private[compiler] def isOfPresentText(symbol: Symbol): Boolean = firstSymbolId.exists(
    _ <= symbol.id
  )

  /** Compile the unit again because a definition it uses was replaced */
  private[compiler] def typeAgain(): Unit =
    val first = firstSymbolId.filterNot(_ => sourceFile.isChanged)
    reload()
    firstSymbolId = first

  def toSourceLocation(nodeLocation: LinePosition) =
    val codeLineAt: String = nodeLocation
      .map { loc =>
        val line = sourceFile.sourceLine(loc.line)
        line
      }
      .getOrElse("")

    SourceLocation(sourceFile.relativeFilePath, sourceFile.fileName, codeLineAt, nodeLocation)

  def findRelationRef(name: String): Option[LogicalPlan] =
    var result: Option[Relation] = None
    resolvedPlan.traverse {
      case r: NamedRelation if r.name.leafName == name =>
        result = Some(r)
    }
    result

  override def compare(that: CompilationUnit): Int = sourceFile.file.compare(that.sourceFile.file)

end CompilationUnit

/** The compilation units of the source files that a compiler finds in its source folders */
class CompilationUnitCache:
  import CompilationUnitCache.*

  private val folders = SourceFolders()
  private val units   = scala.collection.mutable.Map.empty[String, CompilationUnit]
  @volatile
  private var current: Listing = Listing(Nil, Nil)

  /**
    * The units of the files that are now in `sourceFolders` and their `catalog/` folders, in the
    * order of their paths. A file has the same unit as long as it is there; `onRemoved` gets the
    * units whose files are gone
    */
  def unitsIn(sourceFolders: List[String])(
      onRemoved: CompilationUnit => Unit
  ): List[CompilationUnit] =
    val files =
      sourceFolders.flatMap(folders.listWorkFolder) ++
        // The catalog folder (the `wvlet catalog import` target, #1881) is always loaded so that
        // schema-bound table types are available for offline query validation. The regular source
        // scan may miss it: catalog/<name>/ subfolders have no source files at the top level
        sourceFolders.flatMap(path => folders.listSourceFilesRecursively(s"${path}/catalog"))
    val last = current
    // A kept listing has the same objects
    if files.corresponds(last.files)(_ eq _) then
      last.units
    else
      synchronized {
        val byPath = files.distinctBy(_.path)
        val paths  = byPath.iterator.map(_.path).toSet
        units.keys.filterNot(paths.contains).toList.foreach(units.remove(_).foreach(onRemoved))
        val sorted =
          byPath
            .map(f =>
              units.getOrElseUpdate(
                f.path,
                CompilationUnit(SourceFile.fromFile(f), isPreset = false)
              )
            )
            .sorted
        current = Listing(files, sorted)
        sorted
      }

  end unitsIn

end CompilationUnitCache

object CompilationUnitCache:
  private case class Listing(files: List[VirtualFile], units: List[CompilationUnit])

object CompilationUnit extends LogSupport:
  val empty: CompilationUnit = CompilationUnit(NoSourceFile)

  def fromWvletString(text: String) = CompilationUnit(SourceFile.fromWvletString(text))

  /** The text of a Wvlet file in an editor, which may have syntax errors */
  def ofEditor(text: String): CompilationUnit =
    val unit = fromWvletString(text)
    unit.keepsIntactStatements = true
    unit

  def fromSqlString(text: String) = CompilationUnit(SourceFile.fromSqlString(text))

  /** A unit declaring functions that a host application registered, as `def … = native` */
  def ofHostFunctions(text: String) = CompilationUnit(
    SourceFile.fromWvletString(text),
    isHostFunctions = true
  )

  def fromFile(path: String) = CompilationUnit(SourceFile.fromFile(path))

  def fromPath(path: String): List[CompilationUnit] =
    // List all *.wv and .sql files under the path
    toUnits(SourceIO.listSourceFiles(path))

  /** The source files of a work folder, as a compiler finds them in its source folders */
  def fromWorkFolder(path: String): List[CompilationUnit] = toUnits(
    SourceFolders().listWorkFolder(path)
  )

  /**
    * Load all source files of a `catalog/` folder (#1881). Unlike [[fromPath]], every subfolder is
    * scanned, since the catalog layout (`catalog/<name>/<schema>.wv`) has no source files at the
    * intermediate levels
    */
  def fromCatalogPath(path: String): List[CompilationUnit] = toUnits(
    SourceIO.listSourceFilesRecursively(path)
  )

  private def toUnits(files: Seq[VirtualFile]): List[CompilationUnit] =
    files.map(f => CompilationUnit(SourceFile.fromFile(f), isPreset = false)).toList.sorted

  def stdLib: List[CompilationUnit] =
    StdLib
      .allFiles
      .map { case (file, content) =>
        CompilationUnit(SourceFile.fromString(file, content), isPreset = true)
      }
      .toList

end CompilationUnit
