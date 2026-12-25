package wvlet.lang.compiler.transform

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.mutable

/**
  * The mistakes in a flow definition that no stage body shows: settings that nothing reads, names
  * that nothing defines, and stages that can never start. Each one is an error at its place in the
  * source, before any stage runs
  */
object FlowCheck:

  /** What the value of a setting must be */
  private case class Setting(expected: String, accepts: Expression => Boolean)

  private val duration = Setting("a duration, such as 5m", _.isInstanceOf[DurationLiteral])
  private val boolean  = Setting("true or false", _.isInstanceOf[BooleanLiteral])

  private def integerFrom(min: Int): Setting = Setting(
    s"an integer of at least ${min}",
    {
      case n: LongLiteral =>
        n.value >= min && n.value <= Int.MaxValue
      case _ =>
        false
    }
  )

  private val activation = Setting(
    "an activation, such as activate('webhook', url = '...')",
    isCallOf("activate")
  )

  private val backoffs = List("constant", "linear", "exponential")

  private val stageSettings: List[(String, Setting)] = List(
    "retries"     -> integerFrom(0),
    "retry_delay" -> duration,
    "backoff"     ->
      Setting(
        s"one of ${backoffs.map(b => s"'${b}'").mkString(", ")}",
        {
          case s: StringLiteral =>
            backoffs.contains(s.unquotedValue)
          case _ =>
            false
        }
      ),
    "max_retry_delay" -> duration,
    "timeout"         -> duration,
    "heartbeat"       -> duration,
    "poll_interval"   -> duration,
    "concurrency"     -> integerFrom(1),
    "retry_uncertain" -> boolean,
    "retry_failed"    -> boolean
  )

  private val flowSettings: List[(String, Setting)] = List(
    "schedule" ->
      Setting(
        "a cron schedule, such as cron('0 2 * * *')",
        {
          case f: FunctionApply =>
            f.args.size == 1 && isCallOf("cron")(f)
          case e =>
            e.isInstanceOf[StringLiteral]
        }
      ),
    "timezone" -> Setting("the name of a time zone, such as 'UTC'", _.isInstanceOf[StringLiteral]),
    "concurrency" -> integerFrom(1),
    "keep_runs"   -> integerFrom(0),
    "timeout"     -> duration,
    "on_failure"  -> activation,
    "on_success"  -> activation,
    "on_finish"   -> activation
  )

  /** A call like `cron('...')`, whose first argument is a string */
  private def isCallOf(name: String)(e: Expression): Boolean =
    e match
      case f: FunctionApply =>
        val isNamed =
          f.base match
            case n: NameExpr =>
              n.fullName == name
            case _ =>
              false
        isNamed &&
        f.args.headOption.exists(a => a.name.isEmpty && a.value.isInstanceOf[StringLiteral])
      case _ =>
        false

  /** Fails at the first mistake of the flow */
  def check(flow: FlowDef)(using ctx: Context): Unit =
    val stages = flow.allStages
    checkSettings(flow.config, flowSettings, s"flow '${flow.name.name}'")
    checkSchedule(flow)
    stages.foreach { s =>
      s.body match
        case Some(_: FlowShell) =>
          ShellStage.needsOf(s)
        case _ =>
          checkSettings(s.config, stageSettings, s"stage '${s.name.name}'")
    }
    checkDependency(flow)
    checkJumps(flow, stages)
    checkStageNames(flow, stages)
    checkCycles(stages)

  /** Fails if the value of a setting that every stage has is not one it can have */
  private[transform] def checkStageSetting(item: ConfigItem)(using ctx: Context): Unit =
    stageSettings
      .collectFirst {
        case (key, setting) if key == item.key.unquotedValue =>
          setting
      }
      .foreach(checkValue(item, _))

  /**
    * Fails if the flow delivers to a target that is not one of `targets`: the activation sinks and
    * the connectors of the profile that runs it. A target that is a parameter of the flow is known
    * only once the run binds it
    */
  def checkActivationTargets(flow: FlowDef, targets: Set[String])(using ctx: Context): Unit =
    def check(target: Expression): Unit =
      target match
        case s: StringLiteral if targets.contains(s.unquotedValue)               =>
        case i: Identifier if flow.params.exists(_.name.name == i.unquotedValue) =>
        case other                                                               =>
          val name =
            other match
              case s: StringLiteral =>
                s"'${s.unquotedValue}'"
              case e =>
                e.toString
          fail(
            StatusCode.INVALID_ARGUMENT,
            s"No activation target is named ${name}. Use one of ${targets
                .toList
                .sorted
                .mkString(", ")}, or add a connector of that name to the profile",
            other.span
          )
    flow
      .config
      .map(_.value)
      .foreach {
        case f: FunctionApply if isCallOf("activate")(f) =>
          check(f.args.head.value)
        case _ =>
      }
    flow
      .allStages
      .flatMap(_.body)
      .foreach {
        _.traverse { case a: FlowActivate =>
          check(a.target)
        }
      }

  end checkActivationTargets

  private def checkSettings(items: List[ConfigItem], settings: List[(String, Setting)], of: String)(
      using ctx: Context
  ): Unit = items.foreach { item =>
    val key = item.key.unquotedValue
    settings.collectFirst { case (`key`, setting) =>
      setting
    } match
      case Some(setting) =>
        checkValue(item, setting)
      case None =>
        fail(
          StatusCode.SYNTAX_ERROR,
          s"Unknown setting '${key}' of ${of}. Use one of ${settings.map(_._1).mkString(", ")}",
          item.span
        )
  }

  private def checkValue(item: ConfigItem, setting: Setting)(using ctx: Context): Unit =
    if !setting.accepts(item.value) then
      fail(
        StatusCode.SYNTAX_ERROR,
        s"${item.key.unquotedValue} must be ${setting.expected}",
        item.span
      )

  /** Fails if the scheduler could not tell when to run the flow */
  private def checkSchedule(flow: FlowDef)(using ctx: Context): Unit = flow
    .config
    .foreach { item =>
      (item.key.unquotedValue, item.value) match
        case ("schedule", s: StringLiteral) =>
          checkCron(s)
        case ("schedule", f: FunctionApply) =>
          f.args
            .map(_.value)
            .foreach {
              case s: StringLiteral =>
                checkCron(s)
              case _ =>
            }
        case ("timezone", s: StringLiteral) if !TimeZoneCompat.isKnown(s.unquotedValue) =>
          fail(
            StatusCode.INVALID_ARGUMENT,
            s"Unknown time zone '${s
                .unquotedValue}'. Use a name such as 'UTC' or 'America/Los_Angeles'",
            s.span
          )
        case _ =>
    }

  private def checkCron(schedule: StringLiteral)(using ctx: Context): Unit =
    val cron =
      try
        CronExpression.parse(schedule.unquotedValue)
      catch
        case e: WvletLangException =>
          fail(e.statusCode, e.message, schedule.span)
    if !cron.canFire then
      fail(
        StatusCode.INVALID_ARGUMENT,
        s"Cron expression '${cron.expression}' never fires: none of its months has such a day",
        schedule.span
      )

  private def checkDependency(flow: FlowDef)(using ctx: Context): Unit = flow
    .dependency
    .map {
      case d: DependsOnFlow =>
        d.flowName
      case p: FlowStatePredicate =>
        p.flowName
    }
    .foreach { ref =>
      checkFlowName(
        ref,
        s"Flow '${ref.fullName}', which flow '${flow.name.name}' depends on, is not found"
      )
    }

  private def checkJumps(flow: FlowDef, stages: List[StageDef])(using ctx: Context): Unit =
    for
      s    <- stages
      body <- s.body
    do
      body.traverse { case j: FlowJump =>
        checkFlowName(
          j.targetFlow,
          s"Flow '${j.targetFlow.fullName}', to which stage '${s.name.name}' of flow '${flow
              .name
              .name}' jumps, is not found"
        )
      }

  private def checkFlowName(ref: NameExpr, notFound: String)(using ctx: Context): Unit =
    val isDefined = ctx
      .findAllSymbolsByName(Name.termName(ref.fullName))
      .exists(_.tree.isInstanceOf[FlowDef])
    if !isDefined then
      fail(StatusCode.FLOW_NOT_FOUND, notFound, ref.span)

  private def checkStageNames(flow: FlowDef, stages: List[StageDef])(using ctx: Context): Unit =
    val defined = mutable.Map.empty[String, StageDef]
    stages.foreach { s =>
      val name = s.name.name
      defined
        .get(name)
        .foreach { first =>
          fail(
            StatusCode.SYNTAX_ERROR,
            s"Stage '${name}' is already defined at line ${ctx
                .sourceLocationAt(first.span)
                .position
                .line} of flow '${flow.name.name}'. Give each stage its own name",
            s.span
          )
        }
      defined(name) = s
    }
    for
      s   <- stages
      ref <- s.dependsOn
      if !defined.contains(ref.fullName)
    do
      fail(
        StatusCode.STAGE_NOT_FOUND,
        s"Stage '${ref.fullName}', which stage '${s
            .name
            .name}' depends on, is not defined in flow '${flow.name.name}'",
        ref.span
      )

  end checkStageNames

  /** Fails if stages wait for each other, as then none of them can start */
  private def checkCycles(stages: List[StageDef])(using ctx: Context): Unit =
    val stageOf = stages.map(s => s.name.name -> s).toMap
    val checked = mutable.Set.empty[String]

    // `waiting` holds the stages that wait for `s`, the nearest first
    def visit(s: StageDef, waiting: List[StageDef]): Unit =
      if !checked.contains(s.name.name) then
        val path = s :: waiting
        for
          ref <- s.upstreamRefs ++ s.trigger.toList.flatMap(_.stageRefs)
          up  <- stageOf.get(ref.fullName)
        do
          path.indexWhere(_ eq up) match
            case -1 =>
              visit(up, path)
            case 0 =>
              fail(
                StatusCode.CYCLIC_SYMBOL_REFERENCE,
                s"Stage '${up.name.name}' reads itself. To read a table of the same name, rename " +
                  "the stage",
                ref.span
              )
            case i =>
              val cycle = (path.take(i + 1).reverse :+ up).map(_.name.name)
              fail(
                StatusCode.CYCLIC_SYMBOL_REFERENCE,
                s"Stages wait for each other in a cycle: ${cycle
                    .sliding(2)
                    .map(p => s"'${p.head}' waits for '${p.last}'")
                    .mkString(", ")}",
                ref.span
              )
        checked += s.name.name

    stages.foreach(visit(_, Nil))

  end checkCycles

  private def fail(code: StatusCode, message: String, span: Span)(using ctx: Context): Nothing =
    throw code.newException(message, ctx.sourceLocationAt(span))

end FlowCheck
