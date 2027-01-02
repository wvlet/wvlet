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

import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.CompileWith
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.transform.FlowParams
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.Query
import wvlet.lang.model.plan.RunFlow
import wvlet.lang.runner.FlowLowering.LoweredStage
import wvlet.lang.runner.engine.WvletEngineSession

/**
  * Compiles a flow, as loaded, again for one of its stages, with the types that the remote files it
  * reads have now, and gives the context to run it in. None when there are none to read
  */
type StageTyping = (FlowDef, String) => Option[(FlowDef, Context)]

object StageTyping:
  val none: StageTyping = (_, _) => None

/** Compiles the flows of a work folder for the runners of every platform */
object FlowLoader:

  /** Flow definitions compiled from the .wv sources of a work folder, with their defining units */
  case class LoadedFlows(
      flows: List[(CompilationUnit, FlowDef)],
      compileResult: CompileResult,
      typesFiles: Boolean,
      compileWith: CompileWith = CompileWith.default
  ):
    /**
      * Loading sends no request for the remote files that stages read: a stage gets their types
      * right before it runs, as they are then
      */
    def typeStage: StageTyping =
      (flow, stage) =>
        for
          unit <- unitOf(flow)
          if typesFiles
          (result, typed) <- compileResult.withRemoteTypes(unit, flow, Some(stage), compileWith)
          // The same text, so the same place
          f <- FlowLoader.flowsOf(typed).find(f => f.name == flow.name && f.span == flow.span)
        yield f -> result.context.withCompilationUnit(typed).newContext(Symbol.NoSymbol)

    // The unit of `flow`, by its place when a jump found it by its symbol: names may repeat
    private def unitOf(flow: FlowDef): Option[CompilationUnit] = flows
      .find(_._2 eq flow)
      .orElse(
        flows.filter((_, f) => f.name == flow.name && f.span == flow.span) match
          case List(one) =>
            Some(one)
          case _ =>
            None
      )
      .map(_._1)

    /** The flow with the given name, or a FLOW_NOT_FOUND error listing the available flows */
    def find(name: String): (CompilationUnit, FlowDef) = flows
      .find(_._2.name.name == name)
      .getOrElse(throw errorOfMissing(name))

    /** The compile error of the file that defines the flow, if that is why it is missing */
    private def errorOfMissing(name: String): Throwable =
      val failures = compileResult.failureReport
      failures
        .collectFirst {
          case (unit, e) if flowsIn(unit.unresolvedPlan).exists(_.name.name == name) =>
            e
        }
        .getOrElse {
          val available =
            s"Flow '${name}' is not found. Available flows: ${flows
                .map(_._2.name.name)
                .mkString(", ")}"
          // A file that can't be parsed may define the flow
          val message =
            if failures.isEmpty then
              available
            else
              s"${available}\nFiles with compile errors:\n${failures
                  .values
                  .map(_.getMessage)
                  .mkString("\n")}"
          StatusCode.FLOW_NOT_FOUND.newException(message)
        }

  end LoadedFlows

  /**
    * Parse a flow reference (`F` or `F(segment = 'a')`) with the regular wvlet parser, so the CLI,
    * the server, and the `run flow` statement share one syntax
    */
  def parseFlowCall(input: String): (String, List[FunctionArg]) =
    val unit = CompilationUnit.fromWvletString(s"run flow ${input}")
    // Logs no tokens: which of the values are secrets isn't known before the flow is
    val plan = ParserPhase.parseOnly(unit, isContextUnit = false)
    var parsed: Option[(String, List[FunctionArg])] = None
    plan.traverse { case q: Query =>
      q.child match
        case r: RunFlow =>
          parsed = Some((r.flowName.fullName, r.args))
        case _ =>
    }
    parsed.getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Invalid flow reference '${UrlRedaction.redact(
              input
            )}': expected a flow name or a flow call like \"F(param = 'value')\""
        )
    )

  /**
    * Compile all .wv files in the work folder and collect flow definitions. With the `profile` that
    * will run them, the in-process wvlet engine types the data files they read. Runs of the result
    * execute as `principal`, each stage checked against its grants in `accessControl` when it runs.
    * `compileWith` gives the compiler what only some platforms have, such as the tables of the
    * profile's other connectors. `variables` replace the defaults of the project's variables. With
    * `checksStagesOnly`, the other statements of the files aren't checked, so they must never run
    */
  def loadFlows(
      workFolder: String,
      workEnv: WorkEnv,
      profile: Option[Profile] = None,
      principal: Principal = Principal.admin,
      accessControl: AccessControl = AccessControl.allowAll,
      compileWith: CompileWith = CompileWith.default,
      variables: Map[String, String] = Map.empty,
      checksStagesOnly: Boolean = false
  ): LoadedFlows =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(workFolder), workEnv = workEnv)
        .withSchemaFiles(profile.toList.flatMap(_.schemaFiles))
        .withVariableValues(variables)
    )
    compiler.setAccessControl(principal, accessControl, checksStagesOnly = checksStagesOnly)
    val engine = profile.map(_.defaultEngine).filter(WvletEngineSession.isInProcess)
    engine.foreach { e =>
      WvletEngineSession.typeFilesWithEngine(
        compiler,
        workEnv.path,
        WvletEngineSession.readsBinaryAsString(e),
        S3Settings.of(e)
      )
    }
    val compileResult = compileWith(compiler, () => compiler.compile())
    val flows         = compileResult
      .units
      .filterNot(_.isFailed)
      .flatMap(unit => flowsOf(unit).map(unit -> _))
    LoadedFlows(flows, compileResult, typesFiles = engine.isDefined, compileWith)

  end loadFlows

  /** The stage with the types its remote files have now, and the context to run it in */
  private[runner] def typedStage(
      typeStage: StageTyping,
      definition: FlowDef,
      bindings: Map[String, Expression],
      stage: LoweredStage
  )(using ctx: Context): (LoweredStage, Context) = typeStage(definition, stage.name)
    .flatMap { (f, typedContext) =>
      // Compiled for this stage only
      typedContext
        .global
        .addSecrets(StatementSecrets.valuesInArgs(FlowBindings.renderBindings(bindings)))
      FlowLowering
        .lower(FlowParams.substitute(f, bindings))
        .stages
        .find(_.name == stage.name)
        .map(_ -> typedContext)
    }
    .getOrElse(stage -> ctx)

  private def flowsOf(unit: CompilationUnit): List[FlowDef] = flowsIn(unit.resolvedPlan)

  private def flowsIn(plan: LogicalPlan): List[FlowDef] =
    val flows = List.newBuilder[FlowDef]
    plan.traverse { case f: FlowDef =>
      flows += f
    }
    flows.result()

end FlowLoader
