package wvlet.lang.runner.access

import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.engine.WvletEngineSession

/** A compiler on the profile's default engine, which also knows the other connectors */
private[access] def compilerOf(
    profile: Profile,
    executor: QueryExecutor,
    workEnv: WorkEnv
): Compiler =
  val engine = profile.defaultEngine
  val c = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType))
  val catalog = WvletEngineSession.defaultCatalogName(engine).getOrElse("memory")
  val schema  = engine.schema.getOrElse("main")
  c.setDefaultCatalog(
    ConnectorCatalogs.catalogOf(executor.getConnector(engine), engine, catalog, schema)
  )
  engine.schema.foreach(c.setDefaultSchema)
  c.setDefaultConnectionName(engine.name)
  ConnectorCatalogs.register(c, profile, executor.getConnector, executor.isEngineConnector)
  c

/** Runs the unit as `principal`, under the policy of `access` */
private[access] def executeAs(
    compiler: Compiler,
    executor: QueryExecutor,
    access: AccessControl,
    principal: Principal,
    unit: CompilationUnit
): QueryResult =
  compiler.setAccessControl(principal, access)
  val result = compiler.compileSingleUnit(unit)
  if result.hasFailures then
    throw result.failureException
  executor.executeSingle(unit, result.context)

/** The rows of every statement as text, or the first error */
private[access] def rowsOf(r: QueryResult): Seq[String] =
  r.getError.foreach(throw _)
  r.flatten
    .collect { case t: TableRows =>
      t.rows.map(_.values.mkString(","))
    }
    .flatten

/** The rows of the last statement that returned any, or the first error */
private[access] def lastRowsOf(r: QueryResult): Seq[Seq[Any]] =
  r.getError.foreach(throw _)
  r.lastTableRows.map(_.rows.map(_.values.toSeq)).getOrElse(Nil)
