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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.compiler.udf.UdfCalls
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.plan.*
import wvlet.lang.runner.FlowLowering.LoweredStage
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.io.FileSystem
import wvlet.uni.log.LogSupport

/**
  * Which stages of a flow run in other processes, through `launcher`, and what those processes get.
  * The other stages run in the run's owner, on the same database
  *
  * @param profile
  *   The profile of the run, whose default connector holds the tables of the stages
  */
private[runner] class RemoteStages(
    launcher: FlowStageLauncher,
    compileResult: CompileResult,
    profile: Profile
) extends LogSupport:
  import RemoteStages.*

  private val engine = profile.defaultEngine

  private val otherConnectors = profile.connectors.map(_.name).toSet - engine.name

  /** Why no stage of these flows may leave this process */
  val whyNone: Option[String] =
    val others = engine.properties.keySet -- sharedProperties
    if !WvletEngineSession.isInProcess(engine) then
      Some(s"connector '${engine.name}' is not the in-process wvlet engine")
    else if compileResult.context.global.isAccessControlled then
      Some("other processes don't check the access policy")
    else if RemoteAccess.policy != RemoteAccessPolicy.Open then
      Some("other processes don't know the remote paths this one may read")
    else if others.nonEmpty then
      Some(
        s"connector '${engine.name}' sets ${others.toSeq.sorted.mkString(", ")}, which other " +
          "processes don't get"
      )
    else
      None

  /** Fail when some of the stages would leave this process and can't share its tables */
  def checkStorage(stages: List[LoweredStage]): Unit =
    val shared = engine.properties.get("lstore").exists(p => isShared(p.toString))
    if whyNone.isEmpty && !shared then
      stages
        .find(whyNotOf(_).isEmpty)
        .foreach { ls =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Stage ${ls
                  .name} runs in another process, which can't read the tables of connector " +
                s"'${engine
                    .name}' on this host: set the connector's lstore property to a folder of " +
                "an object store, such as s3://bucket/path"
            )
        }

  // By the kind of stage alone, without looking into its query
  private def whyNotOf(ls: LoweredStage): Option[String] =
    if ls.activity.isDefined || ls.shell.isDefined then
      Some("it runs commands or activities")
    else if ls.stage.engine.exists(_.leafName != engine.name) then
      Some("it runs on another connector")
    else
      ls.body match
        case None =>
          Some("it has no query")
        case Some(s: SaveTo) if s.isForTable && s.saveOptions.isEmpty =>
          None
        case Some(a: AppendTo) if a.isForTable =>
          None
        case Some(_: Save) =>
          Some("it writes something else than rows of a table")
        case _ =>
          None

  /** Why the stage must run in this process, or None when another one can run it */
  def whyNot(flowName: String, ls: LoweredStage)(using ctx: Context): Option[String] = whyNone
    .orElse(whyNotOf(ls))
    .orElse(Option.when(repeatedFlows.contains(flowName))(s"several flows are named ${flowName}"))
    .orElse(sources.left.toOption)
    .orElse {
      // References to stages aren't tables yet, and expanding leaves them as they are
      whyNotQuery(GenSQL.expand(ls.body.get, ctx), otherConnectors)
    }

  // The other process finds the flow by its name alone
  private lazy val repeatedFlows: Set[String] =
    val names = List.newBuilder[String]
    compileResult
      .units
      .foreach(
        _.resolvedPlan
          .traverse { case f: FlowDef =>
            names += f.name.name
          }
      )
    names.result().groupBy(identity).filter(_._2.size > 1).keySet

  // The project's files by relative path, or why they can't be sent
  private lazy val sources: Either[String, Map[String, String]] =
    val folder = compileResult.compiler.compilerOptions.sourceFolders.headOption.getOrElse(".")
    val root   = SourceIO.absolutePath(folder).stripSuffix("/")
    val files  = compileResult
      .units
      .filterNot(_.isPreset)
      .map { u =>
        val f    = u.sourceFile
        val path =
          if f.isInMemory then
            f.relativeFilePath
          else
            SourceIO.absolutePath(f.relativeFilePath).stripPrefix(s"${root}/")
        path -> f.getContentAsString
      }
    files.find((path, _) => !isRelative(path)) match
      case Some((path, _)) =>
        Left(s"${path} is outside the project")
      case None =>
        val manifest =
          Option.when(WvletProject.isRoot(root)) {
            WvletProject.ManifestFileName ->
              FileSystem.readString(WvletProject.manifestPathOf(root))
          }
        Right(files.toMap ++ manifest)

  /** Run the stage in another process. Only for a stage without a reason not to ([[whyNot]]) */
  def run(
      plan: FlowRunPlan,
      stage: String,
      attempt: Int,
      runTime: String,
      inputs: Map[String, Long],
      request: Option[String],
      heartbeat: () => Unit
  ): FlowStageOutcome = launcher.run(
    FlowStageTask(
      runId = plan.runId,
      flowName = plan.flowName,
      stage = stage,
      attempt = attempt,
      args = plan.args,
      runTime = runTime,
      sources = sources.getOrElse(Map.empty),
      variables = compileResult.compiler.compilerOptions.variableValues,
      engine = FlowStageEngineSpec(
        engine.name,
        engine.catalog,
        engine.schema,
        engine.properties.map((k, v) => k -> v.toString)
      ),
      inputs = inputs,
      request = request
    ),
    heartbeat
  )

end RemoteStages

private[runner] object RemoteStages:
  /**
    * The connector properties that another process gets. Never add one that may hold a credential
    * or a path of this host
    */
  val sharedProperties: Set[String] = Set(
    "lstore",
    "lstoreExpiryBytes",
    "lstoreExpiryFiles",
    "s3Region",
    "s3Endpoint",
    "s3PathStyle",
    "s3Anonymous",
    "binaryAsString"
  )

  // Table functions whose rows depend only on their arguments. Others may read files
  private val pureTableFunctions = Set("unnest", "generate_series", "range", "sequence")

  // A file:// URI names a file of this host
  private def isShared(path: String): Boolean =
    RemoteAccess.isRemote(path) && !path.toLowerCase.startsWith("file:")

  /** Whether `path` names a file inside the folder it is relative to */
  def isRelative(path: String): Boolean =
    path.nonEmpty && !SourceIO.isAbsolutePath(path) && !path.contains("://") &&
      !path.split("[/\\\\]").contains("..")

  /**
    * What the write of `request` committed to table `table`, or else what the table holds now. None
    * when it isn't in an L-Store database
    */
  def outcomeOf(
      session: WvletEngineSession,
      table: String,
      request: Option[String]
  ): Option[FlowStageOutcome] = request
    .flatMap(session.committedRequest(table, _))
    .orElse(session.storedVersion(table))
    .map(FlowStageOutcome(_, session.rowCount(table)))

  /** `query`, reading each table of `versions` at its version */
  def pinned(query: Relation, versions: Map[String, Long]): Relation =
    def pin(plan: LogicalPlan): LogicalPlan = plan
      .transformUp {
        case t: TableRef if t.pin.isEmpty && versions.contains(t.name.fullName) =>
          t.copy(pin = Some(TablePin.AtVersion(versions(t.name.fullName))))
      }
      .transformUpExpressions { case e: Expression =>
        e.mapPlans(pin)
      }
    if versions.isEmpty then
      query
    else
      pin(query).asInstanceOf[Relation]

  /** Why another process can't run the expanded `query` as this one does */
  private[runner] def whyNotQuery(
      query: LogicalPlan,
      otherConnectors: Set[String]
  ): Option[String] =
    var why: Option[String]         = None
    def found(reason: String): Unit = why = why.orElse(Some(reason))
    def file(path: String): Unit    =
      if !isShared(path) then
        found(s"it reads the local file ${path}")
    def visit(plan: LogicalPlan): Unit =
      plan.traverse {
        case f: FileScan =>
          file(f.path.unquotedValue)
        case f: FileRef =>
          file(f.filePath)
        case s: Save if otherConnectors.contains(s.targetName.takeWhile(_ != '.')) =>
          found(s"it writes ${s.targetName} of another connector")
        case t: TableScan if t.connectorName.exists(otherConnectors) =>
          found(s"it reads connector '${t.connectorName.get}'")
        // A name that the compiler couldn't look up in its connector
        case t: TableRef if otherConnectors.contains(t.name.fullName.takeWhile(_ != '.')) =>
          found(s"it reads ${t.name.fullName} of another connector")
        case t: TableFunctionCall if !pureTableFunctions.contains(t.name.fullName.toLowerCase) =>
          found(s"it calls the table function ${t.name.fullName}")
        case r: RawSQL =>
          found("it runs raw SQL")
        case m: ModelScan =>
          found(s"it reads model ${m.name.name}, which runs on its own connector")
      }
      plan.traverseExpressions { case e: Expression =>
        e.mapPlans { p =>
          visit(p)
          p
        }
      }
    visit(query)
    if UdfCalls.inPlan(query) then
      found("it calls a user-defined function")
    why

  end whyNotQuery

end RemoteStages
