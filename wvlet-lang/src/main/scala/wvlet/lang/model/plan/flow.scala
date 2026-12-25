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
package wvlet.lang.model.plan

import wvlet.lang.api.Span
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.TermName
import wvlet.lang.model.DataType.*
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * FlowOp is a marker trait for flow/workflow operators.
  *
  * Flow operators are control flow constructs that orchestrate when and how stages are executed.
  * They extend Relation for compatibility with the existing parser infrastructure, but they are
  * semantically different from pure data transformations.
  *
  * Design rationale:
  *   - Semantic clarity: Flow operators can be distinguished via pattern matching on FlowOp
  *   - Type safety: Can use `case f: FlowOp` to match flow operators specifically
  *   - Compatibility: Extends Relation to work with existing pipe chain parsing
  *   - Cleaner compiler passes: Type checking can treat FlowOp differently from regular Relations
  *
  * Note: This is a transitional design. A future refactoring may fully separate FlowOp from
  * Relation if the execution layer requires different semantics.
  */
trait FlowOp extends Relation

/**
  * ConfigItem represents a key-value configuration item in a with { } block.
  *
  * Example:
  * {{{
  * with {
  *   retries: 3
  *   timeout: 5m
  * }
  * }}}
  *
  * @param key
  *   The configuration key identifier
  * @param value
  *   The configuration value expression
  * @param span
  *   Source location
  */
case class ConfigItem(key: Identifier, value: Expression, span: Span) extends LeafExpression:
  override protected def structuralType: wvlet.lang.model.DataType = value.dataType

/**
  * StageTrigger represents a condition that determines when a stage should run.
  *
  * Triggers allow stages to execute based on the state of other stages.
  *
  * Example:
  * {{{
  * stage fallback if primary.failed = from backup | recover()
  * stage cleanup if a.done and b.done = call cleanup_service()
  * }}}
  */
sealed trait StageTrigger:
  def span: Span

  /** The stages whose states the condition reads */
  def stageRefs: List[NameExpr] =
    this match
      case StatePredicate(stageName, _, _) =>
        List(stageName)
      case TriggerAnd(left, right, _) =>
        left.stageRefs ::: right.stageRefs
      case TriggerOr(left, right, _) =>
        left.stageRefs ::: right.stageRefs

/**
  * StatePredicate represents a condition based on a stage's state.
  *
  * @param stageName
  *   The name of the stage to check
  * @param stateName
  *   The state to check for ("failed" or "done")
  * @param span
  *   Source location
  */
case class StatePredicate(stageName: NameExpr, stateName: String, span: Span) extends StageTrigger

/**
  * TriggerAnd represents a logical AND of two trigger conditions.
  */
case class TriggerAnd(left: StageTrigger, right: StageTrigger, span: Span) extends StageTrigger

/**
  * TriggerOr represents a logical OR of two trigger conditions.
  */
case class TriggerOr(left: StageTrigger, right: StageTrigger, span: Span) extends StageTrigger

/**
  * UnaryFlowOp is a flow operator with a single child relation.
  *
  * Most flow operators transform or wrap a single input relation. The relation type is propagated
  * from the child.
  */
trait UnaryFlowOp extends FlowOp with UnaryRelation:
  override def relationType: RelationType = child.relationType

/**
  * StageDef represents a named stage within a flow definition.
  *
  * A stage is a named step in a data pipeline that can:
  *   - Read from other stages (via inputRefs)
  *   - Have control dependencies (via dependsOn)
  *   - Have conditional triggers (via trigger)
  *   - Have configuration (via config)
  *   - Transform data (via body)
  *
  * @param name
  *   The stage name
  * @param inputRefs
  *   References to source stages (from clause)
  * @param dependsOn
  *   References to stages for control-only dependencies
  * @param trigger
  *   Optional trigger condition for the stage (e.g., if primary.failed)
  * @param config
  *   Configuration items for the stage (e.g., retries, timeout)
  * @param body
  *   The relation/query body of the stage (optional for control-only stages)
  * @param span
  *   Source location
  */
case class StageDef(
    name: TermName,
    inputRefs: List[NameExpr],
    dependsOn: List[NameExpr],
    trigger: Option[StageTrigger],
    config: List[ConfigItem],
    body: Option[Relation],
    span: Span,
    // `stage <name> in <connector> = ...`: run this stage on the named profile connector
    // instead of the flow's default engine (#1861 Phase 2)
    engine: Option[NameExpr] = None
) extends FlowOp:
  override def children: List[LogicalPlan] = body.toList
  override def relationType: RelationType  = body.map(_.relationType).getOrElse(EmptyRelationType)

  /**
    * The names this stage reads or waits for with `from`, `merge`, and `depends on`. A name that is
    * no stage of the flow is a table
    */
  def upstreamRefs: List[NameExpr] =
    val merged = List.newBuilder[NameExpr]
    body.foreach {
      FlowFork
        .removeFrom(_)
        .traverse { case m: FlowMerge =>
          merged ++= m.sources
        }
    }
    inputRefs ++ dependsOn ++ merged.result()

  override def toString: String =
    val inputs =
      if inputRefs.isEmpty then
        ""
      else
        s" from ${inputRefs.map(_.fullName).mkString(", ")}"
    val trig =
      if trigger.isEmpty then
        ""
      else
        s" if ${trigger.get}"
    val conf =
      if config.isEmpty then
        ""
      else
        s" with { ${config.map(c => s"${c.key.unquotedValue}: ${c.value}").mkString(", ")} }"
    val deps =
      if dependsOn.isEmpty then
        ""
      else
        s" depends on ${dependsOn.map(_.fullName).mkString(", ")}"
    val bodyStr = body.map(b => s" | ${b}").getOrElse("")
    s"StageDef[${name.name}]${inputs}${trig}${conf}${deps}${bodyStr}"

end StageDef

/**
  * FlowRoute represents unified routing - both conditional and percentage-based.
  *
  * Routes data to different stages based on conditions or percentages.
  *
  * Example (conditional):
  * {{{
  * route {
  *   case _.age > 18 -> adult
  *   else -> minor
  * }
  * }}}
  *
  * Example (percentage with deterministic partitioning):
  * {{{
  * route by hash(user_id) {
  *   case 50 -> variant_a
  *   case 50 -> variant_b
  * }
  * }}}
  */
case class FlowRoute(
    child: Relation,
    byExpr: Option[Expression],
    cases: List[FlowRouteCase],
    elseTarget: Option[NameExpr],
    span: Span
) extends UnaryFlowOp

/**
  * FlowRouteCase represents a single case in a FlowRoute.
  *
  * Either condition or percentage should be set, not both.
  *
  * @param condition
  *   The condition expression for conditional routing (e.g., _.age > 18)
  * @param percentage
  *   The percentage for percentage-based routing (0-100)
  * @param target
  *   The target stage name to route to
  */
case class FlowRouteCase(
    condition: Option[Expression],
    percentage: Option[Int],
    target: NameExpr,
    span: Span
):
  require(
    condition.isDefined != percentage.isDefined,
    "Either condition or percentage must be set, but not both"
  )

/**
  * FlowFork represents parallel execution of multiple stages.
  *
  * Executes multiple stages in parallel with the same input data.
  *
  * Example:
  * {{{
  * fork {
  *   stage email = activate('email')
  *   stage sms = activate('sms')
  *   stage push = activate('push')
  * }
  * }}}
  */
case class FlowFork(child: Relation, stages: List[StageDef], span: Span) extends UnaryFlowOp

object FlowFork:
  /** The body without its forks, whose stages have inputs of their own */
  def removeFrom(body: LogicalPlan): LogicalPlan = body.transformUp { case f: FlowFork =>
    f.child
  }

/**
  * FlowMerge represents fan-in from multiple stages.
  *
  * Merges data from multiple upstream stages, optionally with a join condition.
  *
  * Example:
  * {{{
  * -- Join multiple stages
  * merge stage_a, stage_b on _.user_id = _.user_id
  *
  * -- Union multiple stages
  * merge stage_a, stage_b | union
  * }}}
  */
case class FlowMerge(sources: List[NameExpr], joinCondition: Option[Expression], span: Span)
    extends FlowOp:
  override def children: List[LogicalPlan] = Nil // Sources are name references, not plans
  override def relationType: RelationType  =
    // A fan-in of multiple stages takes the relation type of its first source, which the Typer
    // resolves from the enclosing flow's stage scope and carries in the tpe field
    tpe match
      case r: RelationType if r.isResolved =>
        r
      case _ =>
        EmptyRelationType

/**
  * RunFlow triggers the execution of a flow definition by name, optionally binding flow parameters:
  * `run flow F(segment = 'a')`.
  *
  * It is a leaf relation whose output is the flow-run summary (one row per stage), so that the
  * result can be piped through query operators or verified with test statements:
  * {{{
  * run flow my_pipeline
  * test _.columns should contain 'state'
  * }}}
  *
  * @param flowName
  *   The name of the flow to run
  * @param args
  *   Arguments bound to the flow parameters (positional or named)
  * @param span
  *   Source location
  */
case class RunFlow(flowName: NameExpr, args: List[FunctionArg], span: Span)
    extends Relation
    with LeafPlan:
  override def children: List[LogicalPlan] = Nil
  override def relationType: RelationType  = RunFlow.summaryType

object RunFlow:
  import wvlet.lang.compiler.Name
  import wvlet.lang.model.DataType

  /**
    * The relation type of a flow-run summary: one row per stage with its terminal state
    */
  val summaryType: SchemaType = SchemaType(
    None,
    Name.typeName("flow_run"),
    List(
      NamedType(Name.termName("stage"), DataType.StringType),
      NamedType(Name.termName("state"), DataType.StringType),
      NamedType(Name.termName("attempts"), DataType.LongType),
      NamedType(Name.termName("error"), DataType.StringType)
    )
  )

/**
  * FlowWait represents a time-based delay in the flow.
  *
  * Pauses execution for a specified duration.
  *
  * Example: `wait('7 days')`
  */
case class FlowWait(child: Relation, duration: Expression, span: Span) extends UnaryFlowOp

/**
  * FlowWaitUntil is an event sensor: it polls its input until at least one row satisfies the
  * condition, then lets the stage proceed. `_.column` in the condition refers to the input row.
  *
  * Example: `from landing_files | wait until _.status = 'ready'`
  */
case class FlowWaitUntil(child: Relation, condition: Expression, span: Span) extends UnaryFlowOp

/**
  * FlowActivate represents sending data to an external system.
  *
  * Example: `activate('email', template: 'promo_v1')`
  */
case class FlowActivate(child: Relation, target: Expression, params: List[Expression], span: Span)
    extends UnaryFlowOp

/**
  * FlowJump represents a jump to another flow.
  *
  * Transfers control to another flow definition.
  *
  * Example: `-> RetentionFlow`
  */
case class FlowJump(child: Relation, targetFlow: NameExpr, span: Span) extends UnaryFlowOp

/**
  * FlowEnd represents the termination of a flow path.
  *
  * Example: `end()`
  */
case class FlowEnd(child: Relation, span: Span) extends UnaryFlowOp

/**
  * FlowDependency represents a dependency relationship between flows.
  *
  * Allows flows to depend on other flows, enabling:
  *   - Sequential flow execution (depends on FlowA)
  *   - Error handling flows (if FlowA.failed)
  *
  * Example:
  * {{{
  * flow DependentFlow depends on ScheduledFlow = { ... }
  * flow RecoveryFlow if ScheduledFlow.failed = { ... }
  * }}}
  */
sealed trait FlowDependency:
  def span: Span

/**
  * DependsOnFlow represents a sequential dependency on another flow.
  *
  * The current flow will only execute after the referenced flow completes successfully.
  *
  * @param flowName
  *   The name of the flow to depend on
  * @param span
  *   Source location
  */
case class DependsOnFlow(flowName: NameExpr, span: Span) extends FlowDependency

/**
  * FlowStatePredicate represents a condition based on another flow's state.
  *
  * @param flowName
  *   The name of the flow to check
  * @param stateName
  *   The state to check for ("failed" or "done")
  * @param span
  *   Source location
  */
case class FlowStatePredicate(flowName: NameExpr, stateName: String, span: Span)
    extends FlowDependency

/**
  * FlowActivity declares a non-SQL activity invocation within a stage body. The activity type is
  * resolved at runtime from registered [[wvlet.lang.runner.activity.ActivityExecutor]] instances.
  *
  * Example:
  * {{{
  * stage investigate = from customers
  *   | for each _.customer_id
  *   activity 'agent.investigate'
  *   with { concurrency: 5, timeout: 30m }
  * }}}
  *
  * Without `for each`, a bare `activity` stage runs once with the stage's input as a single
  * invocation.
  *
  * @param child
  *   The input relation (upstream data)
  * @param activityType
  *   The registered activity type name (string literal)
  * @param span
  *   Source location
  */
case class FlowActivity(child: Relation, activityType: Expression, span: Span) extends UnaryFlowOp

/**
  * ForEachFanOut declares a fan-out: one activity invocation per distinct value of the key
  * expression. Items queue until a concurrency slot is available. Completed items admit the next
  * without waiting for all siblings.
  *
  * Example:
  * {{{
  * from customers | for each _.customer_id activity 'agent.investigate'
  * }}}
  *
  * @param child
  *   The input relation
  * @param keyExpr
  *   The expression producing the fan-out key for each input row
  * @param activity
  *   The activity to invoke for each item
  * @param span
  *   Source location
  */
case class ForEachFanOut(child: Relation, keyExpr: Expression, activity: FlowActivity, span: Span)
    extends UnaryFlowOp

/**
  * FlowShell runs a shell command on a machine of the server. It is always the whole body of a
  * stage:
  * {{{
  * stage full with { cpus: 6 } = sh"run-tests ${commit}"
  * stage shard = from suites | for each _.suite sh"run-tests ${_.suite}"
  * }}}
  *
  * @param child
  *   The input relation, or an [[EmptyRelation]] for a command without `for each`
  * @param forEachKey
  *   The `for each` key. The command runs once per distinct key
  * @param command
  *   The command. Its expressions are values, which never become code of the shell
  * @param span
  *   Source location
  */
case class FlowShell(
    child: Relation,
    forEachKey: Option[Expression],
    command: InterpolatedString,
    span: Span
) extends UnaryFlowOp:
  override def relationType: RelationType = FlowShell.resultType

object FlowShell:
  /** The interpolation prefix of a command */
  val Prefix = "sh"

  /** One row per command */
  val resultType: SchemaType = SchemaType(
    None,
    Name.typeName("shell_result"),
    List(
      NamedType(Name.termName("item_key"), StringType),
      NamedType(Name.termName("state"), StringType),
      NamedType(Name.termName("attempts"), IntType),
      NamedType(Name.termName("output"), StringType),
      NamedType(Name.termName("error"), StringType),
      NamedType(Name.termName("exit_code"), IntType),
      NamedType(Name.termName("machine"), StringType),
      NamedType(Name.termName("started_at"), TimestampType(TimestampField.TIMESTAMP, true)),
      NamedType(Name.termName("ended_at"), TimestampType(TimestampField.TIMESTAMP, true)),
      NamedType(Name.termName("job_id"), StringType)
    )
  )
