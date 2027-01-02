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

import wvlet.uni.io.IO
import wvlet.lang.access.AccessAudit
import wvlet.lang.access.AccessControl
import wvlet.lang.access.AccessFilteredCatalog
import wvlet.lang.access.Principal
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.Span
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.analyzer.DataFilePath
import wvlet.lang.compiler.analyzer.FileSchemaCache
import wvlet.lang.compiler.analyzer.RawSQLUse
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.typer.TyperError
import wvlet.lang.compiler.typer.TyperState
import wvlet.lang.model.RelationType
import wvlet.lang.model.Type
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.plan.ExtendDef
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.FunctionDef
import wvlet.lang.model.plan.Import
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.ModelScan
import wvlet.lang.model.plan.PartialQueryDef
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TopLevelFunctionDef
import wvlet.lang.model.plan.TypeDef
import wvlet.uni.log.LogSupport

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/** An `extend` mapping and the compilation unit that defines it */
case class TypeClassMapping(definition: ExtendDef, unit: CompilationUnit)

/**
  * GlobalContext is a shared context for all compilation units in the same compilation run.
  *
  * This context maintains the mapping from the source file to the corresponding unique Context.
  *
  * @param sourceFolders
  * @param workingFolder
  */
case class GlobalContext(compilerOptions: CompilerOptions):
  // Used for specifying a context file to lookup queries, types, and models
  private var contextUnit: Option[CompilationUnit] = None
  // The number of statements of the session that were compiled
  private var statementCount = 0L

  private[compiler] def nextStatementOrder(): Long =
    statementCount += 1
    statementCount

  /** Whether a statement of the session came after `unit`. All of them come after a file */
  private[compiler] def hasStatementAfter(unit: CompilationUnit): Boolean =
    unit.sessionOrder.getOrElse(0L) < statementCount

  // Atomic, as threads that run a compiled plan may load a file of the standard library
  private val symbolCount          = java.util.concurrent.atomic.AtomicInteger()
  private var rootContext: Context = null

  // The variables with the text of the manifest they are of
  private var loadedVariables: Option[(String, ProjectVariables)] = None

  /** The variables of the project, read again when its `wvlet.json` changed */
  def projectVariables: ProjectVariables =
    val manifest = compilerOptions
      .projectFolder
      .orElse(compilerOptions.sourceFolders.headOption)
      .flatMap(WvletProject.rootOf)
      .map(WvletProject.manifestPathOf)
    val text = manifest.map(IO.readString(_)).getOrElse("")
    loadedVariables match
      case Some((t, variables)) if t == text =>
        variables
      case _ =>
        val variables = manifest
          .map(WvletProject.parseManifest(text, _).variables)
          .getOrElse(ProjectVariables.empty)
          .withOverrides(compilerOptions.variableValues)
        loadedVariables = Some((text, variables))
        variables

  // Loaded data files, etc.
  private val files = new ConcurrentHashMap[NameExpr, VirtualFile]().asScala

  // Loaded contexts for source .wv files
  private val contextTable = new ConcurrentHashMap[SourceFile, Context]().asScala

  // Names already checked for duplicate top-level definitions across compilation units,
  // and the confirmed duplicates (name -> defining file names)
  private val duplicateCheckedNames    = new ConcurrentHashMap[Name, Boolean]().asScala
  private val duplicateDefinitionQueue =
    new java.util.concurrent.ConcurrentLinkedQueue[(Name, List[String])]()

  def duplicateDefinitions: List[(Name, List[String])] = duplicateDefinitionQueue.asScala.toList

  /**
    * Record and return whether the given name still needs a duplicate-definition check. The check
    * runs at most once per name to keep symbol lookup fast
    */
  def needsDuplicateCheck(name: Name): Boolean =
    duplicateCheckedNames.putIfAbsent(name, true).isEmpty

  def addDuplicateDefinition(name: Name, fileNames: List[String]): Unit = duplicateDefinitionQueue
    .add(name -> fileNames)

  // Package-level index of the top-level symbols of all compilation units, used for global
  // symbol lookup without scanning every unit (issue #1811)
  val symbolIndex = GlobalSymbolIndex()

  /**
    * The relation to read in place of a model's query, for a model that `wvlet build` persisted.
    * None inlines the query. Set only while a statement runs that may read built tables
    */
  // The last argument is the connector that reads it, when known
  var builtModelOf: (ModelScan, Symbol, Option[String]) => Option[Relation] = (_, _, _) => None

  // Globally available definitions (Name and Symbols)
  var defs: GlobalDefinitions = scala.compiletime.uninitialized

  var defaultCatalog: Catalog = loadCatalog(compilerOptions)
  var defaultSchema: String   = compilerOptions.schema.getOrElse("main")

  /**
    * The schema where the connection looks up a name without a schema, when it isn't
    * `defaultSchema`: `use schema` doesn't reach the connection, which other sessions may share
    */
  var connectionSchema: Option[String] = None

  /** The schema that a `use` statement chose */
  var chosenSchema: Option[String] = None

  /** The catalog that `use <connector>.<catalog>.<schema>` chose, when it isn't the connection's */
  var chosenCatalog: Option[String] = None

  /** Take names without a schema for tables of `schema`, as `use schema` asks for */
  def useSchema(schema: String): Unit =
    connectionSchema = connectionSchema.orElse(Some(defaultSchema))
    defaultSchema = schema
    chosenSchema = Some(schema)

  /** Forget the chosen schema, as the engine switched to another database */
  def useDatabase(): Unit =
    chosenCatalog = None
    if chosenSchema.isDefined then
      connectionSchema.foreach(defaultSchema = _)
      chosenSchema = None

  /** Runs `body`, which may follow a `use`, and returns to the connection from before */
  def keepingConnection[A](body: => A): A =
    val saved = (
      defaultCatalog,
      defaultSchema,
      connectionSchema,
      chosenSchema,
      chosenCatalog,
      defaultConnectionName
    )
    try
      body
    finally
      defaultCatalog = saved._1
      defaultSchema = saved._2
      connectionSchema = saved._3
      chosenSchema = saved._4
      chosenCatalog = saved._5
      defaultConnectionName = saved._6

  /** Follow `use <connector>`, with the catalog and the schema written after its name */
  def useConnection(
      config: ConnectorConfig,
      catalog: Option[String],
      schema: Option[String]
  ): Unit =
    defaultSchema = schema.orElse(config.schema).getOrElse(config.connectionSchema)
    connectionSchema = Some(config.connectionSchema)
    chosenSchema = schema
    chosenCatalog = catalog.filterNot(c => config.catalog.exists(_.equalsIgnoreCase(c)))

  // Set by `use device auto|local|cluster`; None: as the process's cluster is configured
  var queryPlacement: Option[QueryPlacement] = None

  // Connector-name -> catalog registry for resolving `from <connector>.<table>` references
  // against the connectors activated by the current profile (#1861 Phase 2)
  val connectorCatalogs = scala.collection.mutable.Map.empty[String, ConnectorCatalogEntry]

  /** Register a database imported on the in-process wvlet engine under its alias */
  def addEngineDatabase(alias: String, catalog: Catalog): Unit =
    connectorCatalogs(alias.toLowerCase) = ConnectorCatalogEntry(
      catalog,
      "main",
      site = CatalogSite.Engine
    )

  /**
    * Whether `create database` adds to the databases that a server shares, which users who aren't
    * admins may do with grants
    */
  var sharesDatabases: Boolean = false

  /** The folders of the shared databases, where statements write only through the databases */
  var sharedDatabaseFolders: Seq[String] = Nil

  /** The names of the databases on the in-process engine, without the profile's catalogs */
  def engineDatabaseNames: Set[String] =
    connectorCatalogs
      .collect {
        case (name, e) if e.site == CatalogSite.Engine && !e.isHosted =>
          name
      }
      .toSet

  /** Register a hosted catalog of the profile, whose tables the in-process wvlet engine reads */
  def addHostedCatalog(name: String, catalog: Catalog, defaultSchema: String): Unit =
    connectorCatalogs(name.toLowerCase) = ConnectorCatalogEntry(
      catalog,
      defaultSchema,
      site = CatalogSite.Engine,
      isHosted = true
    )

  // (catalog, schema) locations bound by `table ... in <catalog>.<schema>` declarations,
  // recorded by SymbolLabeler. A non-empty set means an imported static catalog is active for
  // those locations, so DDL statements can warn on targets the snapshot does not know (#1999)
  val declaredTableBindings = scala.collection.mutable.Set.empty[(String, String)]

  // `extend <name> as <type class>[A] = {...}` mappings, keyed by (lower-cased name, type class),
  // with the unit that defines each, recorded by SymbolLabeler
  val typeClassMappings = scala.collection.mutable.Map.empty[(String, String), TypeClassMapping]

  // The files that are being typed because one before them reads the next, innermost first
  private[compiler] var readingQueryFiles: List[CompilationUnit] = Nil

  // Schemas inferred for `from '<file>'` references, validated by file mtime, so interactive
  // recompiles (LSP, REPL) do not re-open DuckDB or re-parse JSON for unchanged files
  val fileSchemaCache = FileSchemaCache()

  var workEnv: WorkEnv = compilerOptions.workEnv

  // The identity statements run as and the policy deciding what it may do. The default policy
  // allows everything, and the compiler then skips access checks altogether
  private var accessPrincipal: Principal  = Principal.admin
  private var accessPolicy: AccessControl = AccessControl.allowAll
  private var audit: AccessAudit          = AccessAudit.none
  private var stagesOnly                  = false

  def principal: Principal         = accessPrincipal
  def accessControl: AccessControl = accessPolicy
  def accessAudit: AccessAudit     = audit

  /** Whether a policy other than allow-all is configured, so statements are checked */
  def isAccessControlled: Boolean = !accessPolicy.isAllowAll
  def isAdmin: Boolean            = accessPolicy.isAdmin(accessPrincipal)

  /**
    * Whether compiling checks no statement, since the process only runs flow stages, each of which
    * `AccessCheck.checkStage` checks before it runs
    */
  def checksStagesOnly: Boolean = stagesOnly

  def setAccessControl(
      principal: Principal,
      accessControl: AccessControl,
      accessAudit: AccessAudit = AccessAudit.none,
      checksStagesOnly: Boolean = false
  ): Unit =
    stagesOnly = checksStagesOnly
    accessPrincipal = principal
    accessPolicy = accessControl
    audit = accessAudit
    filteredCatalogs.synchronized(filteredCatalogs.clear())
    checkedTables.synchronized(checkedTables.clear())

  /**
    * The active connection: the one raw SQL (`sql"..."`), backend table functions, and names
    * without a connector prefix reach, for the access check. `use <connector>` changes it; the
    * context catalog's name when not set
    */
  var defaultConnectionName: Option[String] = None

  // Connection name (lower case) -> the catalogs (lower case) it serves to non-admins
  private var servedCatalogs: Map[String, Set[String]] = Map.empty

  /**
    * Set the catalogs each Snowflake or Trino connection serves (`Profile.servedCatalogs`). Under
    * an access policy, a non-admin reaching such a connection in another catalog finds nothing
    */
  def setServedCatalogs(catalogs: Map[String, Set[String]]): Unit =
    servedCatalogs = catalogs.map((k, v) => k.toLowerCase -> v.map(_.toLowerCase))
    filteredCatalogs.synchronized(filteredCatalogs.clear())

  /** Every catalog a connection is configured to serve */
  def servedCatalogNames: Set[String] = servedCatalogs.values.flatten.toSet

  /** Whether `connection` serves `catalog`: always, for connections without a catalog list */
  def serves(connection: String, catalog: String): Boolean = servedCatalogs
    .get(connection.toLowerCase)
    .forall(_.contains(catalog.toLowerCase))

  // Tables the access check allowed reading, for the scan assertion before execution
  private val checkedTables = scala.collection.mutable.Set.empty[TableName]

  /** Forget the checked tables: each compile checks again, as grants may have changed */
  def clearCheckedTables(): Unit = checkedTables.synchronized(checkedTables.clear())

  /** The checked tables, to give back after another compile */
  def checkedTableNames: Set[TableName] = checkedTables.synchronized(checkedTables.toSet)

  def setCheckedTables(names: Set[TableName]): Unit = checkedTables.synchronized {
    checkedTables.clear()
    checkedTables ++= names
  }

  // What the statements of each unit, as parsed, say about raw SQL, with the plan it was read from
  private val rawSQLUses = ConcurrentHashMap[SourceFile, (LogicalPlan, List[RawSQLUse])]()

  @volatile
  private var rawSQLNames = Set.empty[String]

  @volatile
  private var rawSQLModels = Set.empty[String]

  /** Read again which definitions of the units bring raw SQL, themselves or through others */
  private[compiler] def updateRawSQLUses(units: Iterable[CompilationUnit]): Unit =
    units.foreach { u =>
      val plan = u.unresolvedPlan
      if !Option(rawSQLUses.get(u.sourceFile)).exists(_._1 eq plan) then
        rawSQLUses.put(u.sourceFile, (plan, RawSQLUse.ofUnit(u.sourceFile.fileName, plan)))
    }
    val all = rawSQLUses.values.asScala.flatMap(_._2).toList
    rawSQLNames = RawSQLUse.namesWithRawSQL(all)
    rawSQLModels = all.filter(m => m.models.nonEmpty && reachesRawSQL(m)).flatMap(_.models).toSet

  private[compiler] def reachesRawSQL(use: RawSQLUse): Boolean = use.reaches(rawSQLNames)

  def hasModelWithRawSQL(name: String): Boolean = rawSQLModels.contains(name)

  def addCheckedTable(name: TableName): Unit   = checkedTables.synchronized(checkedTables += name)
  def isCheckedTable(name: TableName): Boolean = checkedTables.synchronized(
    checkedTables.contains(name)
  )

  // Access-filtered views of catalogs and connector entries, by the identity of the original
  private val filteredCatalogs = java.util.IdentityHashMap[AnyRef, AnyRef]()

  /** The catalog as the principal sees it: schemas and tables without `usage` are absent */
  def visibleCatalog(catalog: Catalog): Catalog =
    if !isAccessControlled then
      catalog
    else
      catalog match
        case f: AccessFilteredCatalog =>
          f
        case _ =>
          filteredCatalogs.synchronized {
            filteredCatalogs.get(catalog) match
              case f: Catalog =>
                f
              case _ =>
                val f = AccessFilteredCatalog(catalog, accessPrincipal, accessPolicy)
                filteredCatalogs.put(catalog, f)
                f
          }

  /**
    * A connector entry whose catalogs are filtered like [[visibleCatalog]]. Catalogs of other names
    * that the connection doesn't serve show nothing, except to admins
    */
  def visibleEntry(connection: String, entry: ConnectorCatalogEntry): ConnectorCatalogEntry =
    if !isAccessControlled then
      entry
    else
      def filtered(c: Catalog): Catalog =
        if serves(connection, c.catalogName) then
          visibleCatalog(c)
        else
          AccessFilteredCatalog(c, accessPrincipal, accessPolicy, served = false)
      filteredCatalogs.synchronized {
        filteredCatalogs.get(entry) match
          case e: ConnectorCatalogEntry =>
            e
          case _ =>
            val e = entry.copy(
              catalog =
                if entry.isHosted then
                  AccessFilteredCatalog(
                    entry.catalog,
                    accessPrincipal,
                    accessPolicy,
                    ownTablesOnly = true
                  )
                else
                  visibleCatalog(entry.catalog)
              ,
              catalogProvider = entry.catalogProvider.map(f => (n: String) => filtered(f(n)))
            )
            filteredCatalogs.put(entry, e)
            e
      }

  def init(using rootContext: Context): Unit =
    this.rootContext = rootContext
    defs = GlobalDefinitions(using rootContext)

  def getRootContext: Context                             = rootContext
  def getContextUnit: Option[CompilationUnit]             = contextUnit
  def setContextUnit(unit: CompilationUnit): Unit         = contextUnit = Some(unit)
  def setContextUnit(unit: Option[CompilationUnit]): Unit = contextUnit = unit

  def newSymbolId: Int = symbolCount.incrementAndGet()

  def getFile(name: NameExpr): VirtualFile = files.getOrElseUpdate(name, LocalFile(name.fullName))

  private def loadCatalog(compilerOptions: CompilerOptions): Catalog = InMemoryCatalog(
    catalogName = compilerOptions.catalog.getOrElse("memory"),
    functions = Nil,
    catalogDBType = compilerOptions.dbType
  )

  /**
    * Get the context corresponding to the specific source file in the CompilationUnit
    * @param unit
    * @param scope
    * @return
    */
  def getContextOf(unit: CompilationUnit, scope: Scope = Scope.NoScope): Context =
    contextTable.get(unit.sourceFile) match
      case Some(ctx) =>
        ctx
      case None =>
        val created = Context(global = this, scope = scope, compilationUnit = unit)
        contextTable.putIfAbsent(unit.sourceFile, created) match
          case None =>
            // The unit may already have been labeled in a previous compilation run (e.g.,
            // preset standard library units shared between compilers), so index its known
            // symbols. Registering after winning putIfAbsent seeds the index exactly once
            // even when multiple threads request the context concurrently
            symbolIndex.addAll(unit)
            created
          case Some(existing) =>
            existing

  /**
    * Release a transient compilation unit (e.g. an in-memory LSP document snapshot) from the global
    * symbol index and context table. Long-lived compilers compile a fresh snapshot per editor
    * request; without eviction the stale snapshots accumulate, and their symbols shadow the
    * definitions of the real workspace files
    */
  def releaseUnit(unit: CompilationUnit): Unit =
    symbolIndex.remove(unit)
    typeClassMappings.filterInPlace((_, m) => m.unit ne unit)
    rawSQLUses.remove(unit.sourceFile)
    contextTable.remove(unit.sourceFile)

  def getAllContexts: List[Context]                 = contextTable.values.toList
  def getAllCompilationUnits: List[CompilationUnit] = getAllContexts
    .map(_.compilationUnit)
    .filter(!_.isEmpty)

  /** The statements of the session that later ones may refer to by a name */
  private[compiler] def statementsWithNames: List[CompilationUnit] = getAllCompilationUnits.filter(
    u => u.sessionOrder.isDefined && u.leavesNames
  )

  // Secrets that no compiled text has, such as those in the arguments of the flows that run
  @volatile
  private var addedSecrets = List.empty[StatementSecrets.Values]

  /** Let [[hideSecrets]] also hide `values`, until [[removeSecrets]] gets the same instance */
  def addSecrets(values: StatementSecrets.Values): Unit =
    if !values.isEmpty then
      synchronized {
        addedSecrets = values :: addedSecrets
      }

  def removeSecrets(values: StatementSecrets.Values): Unit = synchronized {
    addedSecrets = addedSecrets.filterNot(_ eq values)
  }

  /** Whether `text` has a secret of [[addSecrets]] */
  def hasAddedSecret(text: String): Boolean = addedSecrets.exists(_.isIn(text))

  /**
    * `message`, such as an error or a log line, without the secrets of the texts that were compiled
    * together, and those of [[addSecrets]]
    */
  def hideSecrets(message: String): String =
    // A statement with a cached plan is only the context unit
    val ofContextUnit = contextUnit.map(_.sourceFile.secretValues)
    (ofContextUnit ++: secretsOfTexts ++: addedSecrets).foldLeft(UrlRedaction.redact(message))(
      (m, values) => values.hide(m)
    )

  /** The secrets of the texts that were compiled together, those of kept statements included */
  def secretsOfTexts: List[StatementSecrets.Values] = getAllCompilationUnits
    .filterNot(_.isPreset)
    .map(_.sourceFile.secretValues)
    .filterNot(_.isEmpty)

end GlobalContext

/**
  * Context conveys the current state of the compilation, including defined types, table
  * definitions, and the current compilation unit.
  *
  * Context and Scope are mutable, and the compiler will update them as it processes the source
  * code.
  */
case class Context(
    // The global context, which will be shared by all Context objects in the same compilation run
    global: GlobalContext,
    outer: Context = Context.NoContext,
    // The owner of the current context. If it is NoSymbol, this is a global context.
    // Usually this is a package symbol
    owner: Symbol = Symbol.NoSymbol,
    scope: Scope = Scope.NoScope,
    compilationUnit: CompilationUnit = CompilationUnit.empty,
    importDefs: List[Import] = Nil,
    // If true, evaluate test expressions
    isDebugRun: Boolean = false,
    queryProgressMonitor: QueryProgressMonitor = QueryProgressMonitor.noOp,
    // Typer-specific state (following Scala 3 pattern)
    typerState: TyperState = TyperState.empty,
    // The connector of a `model <name> in <connector>` body: its tables and dialect
    pinnedCatalog: Option[ConnectorCatalogEntry] = None,
    // Where the queries must run, whatever the session chose: the target of a server's queue
    requiredPlacement: Option[QueryPlacement] = None,
    // Print the paths of data files relative to the work folder, in SQL that is compared, not run
    printsProjectPaths: Boolean = false,
    pinnedModels: PinnedModels = PinnedModels.Inlined,
    // The relation that a build reads in place of a model's query, other than builtModelOf of the
    // statements that run after a build
    persistedModelOf: ModelScan => Option[Relation] = _ => None
) extends LogSupport:
  /**
    * Iterate this context and its enclosing (outer) contexts, innermost first
    */
  def outersIterator: Iterator[Context] = Iterator
    .iterate(this)(_.outer)
    .takeWhile(_ ne Context.NoContext)

  def isContextCompilationUnit: Boolean =
    !compilationUnit.isEmpty &&
      global
        .getContextUnit
        .exists { ctxUnit =>
          ctxUnit eq compilationUnit
        }

  /** `message` without the secrets of the compiled texts, see [[GlobalContext.hideSecrets]] */
  def hideSecrets(message: String): String =
    if global == null then
      UrlRedaction.redact(message)
    else
      global.hideSecrets(message)

  def sourceLocationAt(span: Span): SourceLocation = compilationUnit
    .sourceFile
    .sourceLocationAt(span.start)

  // Get the context catalog (the active engine's catalog)
  def catalog: Catalog = global.visibleCatalog(
    pinnedCatalog.map(_.catalog).getOrElse(global.defaultCatalog)
  )

  // A pinned body keeps its connector's dialect when the statement around it is recompiled
  def dbType: DBType = pinnedCatalog
    .map(_.catalog.dbType)
    .orElse(compilationUnit.dbTypeOverride)
    .getOrElse(catalog.dbType)

  /** A context resolving unqualified tables and functions as the given connector does */
  def withPinnedCatalog(entry: ConnectorCatalogEntry): Context = copy(pinnedCatalog = Some(entry))

  /**
    * Find a catalog registered under the first part of a qualified table name: a connector of the
    * active profile, or a database imported on the in-process wvlet engine
    */
  def connectorCatalog(connectorName: String): Option[ConnectorCatalogEntry] = global
    .connectorCatalogs
    .get(connectorName)
    // Database aliases are case-insensitive, as on the engine
    .orElse(
      global.connectorCatalogs.get(connectorName.toLowerCase).filter(_.site == CatalogSite.Engine)
    )
    .map(global.visibleEntry(connectorName, _))

  /** Whether `name` is a wvlet connector that runs the names it starts: `active`, or the default */
  def isActiveWvlet(name: String, active: Option[String] = None): Boolean = wvletConnector(name)
    .exists(e => active.orElse(global.defaultConnectionName).fold(e.isDefault)(_ == name))

  /** Whether `name` is a wvlet connector whose tables the active engine doesn't know */
  def isOtherWvlet(name: String, active: Option[String] = None): Boolean =
    wvletConnector(name).isDefined && !isActiveWvlet(name, active)

  private def wvletConnector(name: String): Option[ConnectorCatalogEntry] = connectorCatalog(name)
    .filter(e => e.site == CatalogSite.Connector && !e.isHosted && e.catalog.dbType == DBType.Wvlet)

  /** Whether `name` is a database imported on the in-process wvlet engine */
  def isEngineDatabase(name: String): Boolean = connectorCatalog(name).exists(
    _.site == CatalogSite.Engine
  )

  def defaultSchema: String = pinnedCatalog.map(_.defaultSchema).getOrElse(global.defaultSchema)

  /** The schema where the connection itself looks up a name that has none in the SQL */
  def connectionSchema: String = pinnedCatalog
    .map(_.connectionSchema)
    .orElse(global.connectionSchema)
    .getOrElse(global.defaultSchema)

  /** False if no one told the compiler the connection's schema, as when it only prints SQL */
  def isConnectionSchemaKnown: Boolean =
    pinnedCatalog.isDefined || global.connectionSchema.isDefined

  def workEnv: WorkEnv = global.workEnv

  def withDebugRun(isDebug: Boolean): Context = this.copy(isDebugRun = isDebug)
  def withQueryProgressMonitor(monitor: QueryProgressMonitor): Context = this.copy(
    queryProgressMonitor = monitor
  )

  def withProjectPaths(printsProjectPaths: Boolean): Context = this.copy(printsProjectPaths =
    printsProjectPaths
  )

  def withRequiredPlacement(placement: Option[QueryPlacement]): Context = this.copy(
    requiredPlacement = placement
  )

  def withPinnedModels(pinnedModels: PinnedModels): Context = this.copy(pinnedModels = pinnedModels)

  // Typer-specific methods (following Scala 3 pattern)

  /**
    * Set a new typer state
    */
  def withTyperState(ts: TyperState): Context = copy(typerState = ts)

  /**
    * Set the input relation type for typing expressions
    */
  def withInputType(tpe: RelationType): Context = copy(typerState = typerState.withInputType(tpe))

  /**
    * Set the input type from a generic Type
    */
  def withInputType(tpe: Type): Context = copy(typerState = typerState.withInputType(tpe))

  /**
    * Type the queries in the body of a function, given the functions being inlined
    */
  def withActiveFunctions(functions: List[Symbol]): Context = copy(typerState =
    typerState.copy(activeFunctions = functions)
  )

  /**
    * Get the current input relation type
    */
  def inputType: RelationType = typerState.inputType

  /**
    * Add a typing error
    */
  def addTyperError(err: TyperError): Unit = typerState.addError(err)

  /**
    * Check if there are any typing errors
    */
  def hasTyperErrors: Boolean = typerState.hasErrors

  /**
    * Get typing errors in order they were added
    */
  def typerErrors: List[TyperError] = typerState.errorsInOrder

  /**
    * Create a new context with an additional import
    * @param i
    * @return
    */
  def withImport(i: Import): Context = this.copy(
    outer = this,
    scope = scope,
    importDefs = i :: importDefs
  )

  def withCompilationUnit[U](newCompileUnit: CompilationUnit): Context = global
    .getContextOf(newCompileUnit)
    // Propagate debug run flag
    .withDebugRun(isDebugRun)
    // Propagate the same query progress monitor
    .withQueryProgressMonitor(queryProgressMonitor)
    .withRequiredPlacement(requiredPlacement)
    .withPinnedModels(pinnedModels)

  def enter(sym: Symbol): Unit = scope.enter(sym)(using this)

  /**
    * Register a top-level symbol of the current compilation unit, making it visible to global
    * symbol lookup from other compilation units. The symbol's name must already be recorded (via
    * its SymbolInfo or completer), since the global index is keyed by name at registration time
    */
  def enterGlobalSymbol(sym: Symbol): Unit =
    compilationUnit.enter(sym)
    global.symbolIndex.add(compilationUnit, sym)

  def newContext(owner: Symbol): Context = Context(
    global = global,
    outer = this,
    owner = owner,
    scope = scope.newChildScope,
    compilationUnit = compilationUnit,
    importDefs = Nil,
    isDebugRun = isDebugRun,
    queryProgressMonitor = queryProgressMonitor,
    typerState = typerState,
    pinnedCatalog = pinnedCatalog,
    requiredPlacement = requiredPlacement,
    printsProjectPaths = printsProjectPaths,
    pinnedModels = pinnedModels,
    persistedModelOf = persistedModelOf
  )

  def findTermSymbolByName(name: String): Option[Symbol] = findSymbolByName(Name.termName(name))

  /**
    * All visible definitions of the given name: the current scope's symbol (if any) followed by
    * every globally visible top-level definition in source file name order. Used for dialect-aware
    * function resolution, where the same function name may be defined once per target engine across
    * compilation units (e.g. per-engine standard library files)
    */
  def findAllSymbolsByName(name: Name): List[Symbol] =
    val visible   = visibleDefinitions(name)
    val fromScope = scope.lookupSymbol(name).map(s => newerThan(s, name, visible).getOrElse(s))
    (fromScope ++ visible.map(_.symbol)).toList.distinct

  /**
    * The top-level definitions of the name that this unit sees, in lookup order. A session's
    * statement that is compiled again sees what was defined before it, and in the body of a model
    * or function also what was defined later
    */
  private[compiler] def visibleDefinitions(name: Name): List[GlobalSymbolIndex.Entry] =
    val entries = global
      .symbolIndex
      .visibleEntries(name, compilationUnit.packageName, importDefs.map(_.importRef.fullName))
    compilationUnit.sessionOrder match
      case None =>
        entries
      case Some(order) =>
        def isOther(e: GlobalSymbolIndex.Entry) = e.unit ne compilationUnit
        if entries.exists(e => isOther(e) && e.unit.sessionOrder.exists(_ >= order)) then
          val seesLater = isInDefinition
          entries.filter { e =>
            // One of the same order is this statement, compiled for another engine
            !isOther(e) || e.unit.sessionOrder.forall(o => o < order || (seesLater && o > order))
          }
        else
          entries

  private def isInDefinition: Boolean = outersIterator
    .map(_.owner.tree)
    .exists {
      case _: ModelDef | _: FunctionDef | _: TopLevelFunctionDef | _: PartialQueryDef | _: TypeDef |
          _: ExtendDef | _: FlowDef =>
        true
      case _ =>
        false
    }

  /** Whether a statement of the session after this unit has the definition */
  private[compiler] def isLater(e: GlobalSymbolIndex.Entry): Boolean = e
    .unit
    .sessionOrder
    .exists(o => compilationUnit.sessionOrder.forall(_ < o))

  // The later definition that replaces `symbol` of this unit, which its scope has
  private def newerThan(
      symbol: Symbol,
      name: Name,
      visible: => List[GlobalSymbolIndex.Entry]
  ): Option[Symbol] =
    if !name.isTermName || !global.hasStatementAfter(compilationUnit) then
      None
    else
      visible
        .headOption
        .filter(isLater)
        .map(_.symbol)
        .filter(_ => visible.exists(_.symbol eq symbol))

  def findSymbolByName(name: Name): Option[Symbol] =
    // Search the current scope first
    var foundSymbol: Option[Symbol] = scope
      .lookupSymbol(name)
      .map(s => newerThan(s, name, visibleDefinitions(name)).getOrElse(s))

    if foundSymbol.isEmpty then
      // Search the global symbols visible from this unit's package (#93). The index returns
      // the definitions in source file name order so that a name defined in multiple files
      // resolves deterministically
      val entries = visibleDefinitions(name)
      foundSymbol = entries.headOption.map(_.symbol)
      // A top-level name defined in multiple files still shadows the later definitions
      // (#93). Warn once per name
      if foundSymbol.isDefined && global.needsDuplicateCheck(name) then
        // Preset (standard library) units define the same function name once per target
        // engine on purpose, so they never count as user-visible duplicates
        val defining      = entries.filterNot(e => e.unit.isPreset || e.isOfSession)
        val definingFiles =
          if !global.compilerOptions.checksAllUnits &&
            defining.map(_.fileName).distinct.size == defining.size
          then
            defining.map(_.fileName)
          else
            defining.distinctBy(e => projectPathOf(e.unit)).map(_.path)
        if definingFiles.size > 1 then
          global.addDuplicateDefinition(name, definingFiles)
          if global.compilerOptions.logDiagnostics then
            warn(
              s"Duplicate top-level definition of '${name}' in ${definingFiles.mkString(
                  ", "
                )}; the definition in ${definingFiles.head} is used"
            )

    // As a last resort, a name imported by its own name (e.g., import model1) still resolves
    // across all packages, regardless of package visibility
    if foundSymbol.isEmpty && importDefs.exists(_.importRef.leafName == name.name) then
      foundSymbol = global.symbolIndex.findFirstAnywhere(name).map(_.symbol)

    if isContextCompilationUnit then
      trace(s"Looked up ${name} in ${compilationUnit.sourceFile.fileName} => ${foundSymbol}")
    foundSymbol
  end findSymbolByName

  /**
    * The definition whose body a scan of a model reads: the one it was typed with. When it is of a
    * file that was read again since, see [[GlobalSymbolIndex.currentOf]]
    */
  def findModelOf(m: ModelScan): Option[Symbol] =
    val name = Name.termName(m.name.name)
    scope
      .lookupSymbol(name)
      .orElse {
        m.symbol match
          case s if s.isNoSymbol || s.isCompleting || s.name != name =>
            None
          case s
              if s.compilationUnit.sessionOrder.isDefined || s.compilationUnit.isOfPresentText(s) =>
            Some(s)
          case s =>
            global.symbolIndex.currentOf(s.compilationUnit, s).map(_.symbol)
      }
      .orElse(global.symbolIndex.findFirstAnywhere(name).map(_.symbol))

  def findDataFile(path: String): Option[String] = Some(dataFilePath(path)).filter(
    SourceIO.existsFile
  )

  /** The path of a unit's file as the same text, however the file was given */
  private def projectPathOf(u: CompilationUnit): String =
    val file = u.sourceFile
    // A file's path is relative to the current folder, not to the work folder
    projectPath(
      if file.isInMemory then
        file.relativeFilePath
      else
        SourceIO.absolutePath(file.relativeFilePath)
    )

  /**
    * The query file at `path` in the work folder, or, for a path without a folder, the one file of
    * that name in any folder
    */
  def findCompilationUnit(path: String): Option[CompilationUnit] =
    val leafName   = SourceIO.fileName(path)
    val candidates = global
      .getAllCompilationUnits
      .filter(u => u.sourceFile.fileName == leafName && !u.isPreset)
      .distinctBy(projectPathOf)
    val written = projectPath(path)
    candidates
      .find(projectPathOf(_) == written)
      .orElse {
        if leafName != path then
          None
        else
          if candidates.size > 1 then
            val paths = candidates.map(projectPathOf).sorted
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"${path} is in several folders: ${paths.mkString(", ")}. Write its path"
              )
          candidates.headOption
      }

  end findCompilationUnit

  /**
    * Resolve a data file path against the work environment folder. Remote URLs (`s3://...`) and
    * absolute paths (`/...`, `C:\...`) are returned as is.
    */
  def dataFilePath(relativePath: String): String =
    if DataFilePath.isRemote(relativePath) || SourceIO.isAbsolutePath(relativePath) then
      relativePath
    else
      s"${global.compilerOptions.workEnv.path}/${relativePath}"

  /**
    * The path of a data file, as a query has it, relative to the work folder, the same however that
    * folder was given. A remote URL, or an absolute path outside the folder, is returned as is
    */
  def projectPath(path: String): String =
    if DataFilePath.isRemote(path) then
      path
    else if SourceIO.isAbsolutePath(path) then
      val folder = SourceIO.absolutePath(global.compilerOptions.workEnv.path)
      SourceIO.absolutePath(path).stripPrefix(s"${folder.stripSuffix("/")}/")
    else
      IO.path(path).normalize.path

  /**
    * Return a resolved file path or URL
    * @param path
    * @return
    */
  def getDataFile(path: String, at: SourceLocation): String =
    findDataFile(path) match
      case None =>
        throw StatusCode.FILE_NOT_FOUND.newException(s"${path} is not found", at)
      case Some(f) =>
        f

end Context

object Context:
  val NoContext: Context = Context(null)

  def testGlobalContext(path: String): GlobalContext =
    val global = GlobalContext(
      CompilerOptions(sourceFolders = List(path), workEnv = WorkEnv(path = path))
    )
    val rootContext = global.getContextOf(unit = CompilationUnit.empty, scope = Scope.newScope(0))
    // Need to initialize the global context before running the analysis phases
    global.init(using rootContext)
    global

/** Where the tables of a [[ConnectorCatalogEntry]] are read */
enum CatalogSite:
  /** The profile connector of the entry's name */
  case Connector

  /**
    * The in-process wvlet engine: a database imported with `import database '<path>' as <alias>`,
    * whichever connector is active. Its scans carry no connector name
    */
  case Engine

/**
  * A catalog exposed under a connector name from the active profile, with the connector's
  * configured default schema for resolving 2-part `<connector>.<table>` references. Engines that
  * span multiple catalogs (e.g. Trino) additionally carry a catalogProvider so 4-part
  * `<connector>.<catalog>.<schema>.<table>` references can address catalogs other than the
  * configured one (#1867). `isHosted` marks a catalog that a service hosts: only its entry resolves
  * its names, so that a name the entry doesn't show causes no other lookup
  */
case class ConnectorCatalogEntry(
    catalog: Catalog,
    defaultSchema: String,
    catalogProvider: Option[String => Catalog] = None,
    site: CatalogSite = CatalogSite.Connector,
    isHosted: Boolean = false,
    isDefault: Boolean = false
):
  /** The schema where the connector looks up a name without a schema */
  def connectionSchema: String =
    if catalog.dbType == DBType.DuckDB then
      "main"
    else
      defaultSchema

  // Non-primary catalogs are cached per name so repeated 4-part resolutions reuse one Catalog
  // instance (and its lazily fetched metadata) instead of rebuilding it on every reference
  private val resolvedCatalogs = ConcurrentHashMap[String, Catalog]()

  /**
    * Resolve one of this connector's catalogs by name: the primary (configured) catalog, or another
    * catalog of the same connector when a multi-catalog provider is wired
    */
  def catalogFor(name: String): Option[Catalog] =
    if name == catalog.catalogName then
      Some(catalog)
    else
      catalogProvider.map(provider => resolvedCatalogs.computeIfAbsent(name, provider(_)))
