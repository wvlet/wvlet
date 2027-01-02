package wvlet.lang.compiler.transform

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.FlowShell
import wvlet.lang.model.plan.StageDef

/**
  * What the command of an `sh"..."` stage needs of a machine, from the stage's `with { }`. None is
  * the default of `wvlet server job submit`
  */
case class ShellNeeds(
    machine: Option[String] = None,
    cpus: Option[Int] = None,
    memoryBytes: Option[Long] = None,
    exclusive: Boolean = false,
    folder: Option[String] = None,
    timeoutMillis: Option[Long] = None
):
  def withMachine(machine: String): ShellNeeds      = copy(machine = Some(machine))
  def noMachine(): ShellNeeds                       = copy(machine = None)
  def withCpus(cpus: Int): ShellNeeds               = copy(cpus = Some(cpus))
  def noCpus(): ShellNeeds                          = copy(cpus = None)
  def withMemoryBytes(bytes: Long): ShellNeeds      = copy(memoryBytes = Some(bytes))
  def noMemoryBytes(): ShellNeeds                   = copy(memoryBytes = None)
  def withExclusive(exclusive: Boolean): ShellNeeds = copy(exclusive = exclusive)
  def withFolder(folder: String): ShellNeeds        = copy(folder = Some(folder))
  def noFolder(): ShellNeeds                        = copy(folder = None)
  def withTimeoutMillis(millis: Long): ShellNeeds   = copy(timeoutMillis = Some(millis))
  def noTimeoutMillis(): ShellNeeds                 = copy(timeoutMillis = None)

/** The rules of `sh"..."` stages that hold before one runs */
object ShellStage:
  /** The setting that names the machine of a command */
  val MachineKey = "machine"

  // The keys of ShellNeeds, and those of every stage that make sense for a command
  private val needKeys  = List(MachineKey, "cpus", "memory", "exclusive", "folder", "timeout")
  private val otherKeys = List(
    "retries",
    "retry_delay",
    "backoff",
    "max_retry_delay",
    "concurrency",
    "retry_uncertain"
  )

  // Bound for every run (see FlowExecutor)
  private val runValues = Set("run_time", "run_date")

  /** Fails if the stage can't run as written */
  def check(stage: StageDef, body: FlowShell, params: Set[String])(using ctx: Context): Unit =
    needsOf(stage)
    commandOf(body)
    if body.forEachKey.isEmpty then
      checkNames(body, params ++ runValues)

  /** The command with its holes, or an error at the hole that has no place for a value */
  def commandOf(body: FlowShell)(using ctx: Context): ShellCommand =
    val texts =
      body
        .command
        .parts
        .foldLeft(List("")) {
          case (last :: rest, s: StringPart) =>
            (last + s.value) :: rest
          case (texts, _) =>
            "" :: texts
        }
        .reverse
    ShellCommand.parse(texts) match
      case Right(command) =>
        command
      case Left(ShellCommand.Refused(-1, reason)) =>
        fail(s"Can't run this command: ${reason}", body.command.span)
      case Left(ShellCommand.Refused(hole, reason)) =>
        fail(s"A value can't be used here: ${reason}", holesOf(body)(hole).span)

  /** The expressions of the command */
  def holesOf(body: FlowShell): List[Expression] = body
    .command
    .parts
    .filterNot(_.isInstanceOf[StringPart])

  def needsOf(stage: StageDef)(using ctx: Context): ShellNeeds =
    stage
      .config
      .foldLeft(ShellNeeds()) { (needs, item) =>
        val key                          = item.key.unquotedValue
        def expected(what: String)       = fail(s"${key} must be ${what}", item.span)
        def string(what: String): String =
          item.value match
            case s: StringLiteral if s.unquotedValue.trim.nonEmpty =>
              s.unquotedValue
            case _ =>
              expected(what)
        key match
          case MachineKey =>
            needs.withMachine(string("the name of a machine, such as 'm1'"))
          case "folder" =>
            needs.withFolder(string("a folder on the machine, such as '~/work'"))
          case "cpus" =>
            item.value match
              case n: LongLiteral if n.value >= 1 && n.value <= Int.MaxValue =>
                needs.withCpus(n.value.toInt)
              case _ =>
                expected("a number of CPUs, such as 4")
          case "memory" =>
            val what = "a size, such as '16GB'"
            needs.withMemoryBytes(sizeOf(string(what)).getOrElse(expected(what)))
          case "exclusive" =>
            item.value match
              case _: TrueLiteral =>
                needs.withExclusive(true)
              case _: FalseLiteral =>
                needs.withExclusive(false)
              case _ =>
                expected("true or false")
          case "timeout" =>
            item.value match
              case d: DurationLiteral if d.toMillis >= 1000 =>
                needs.withTimeoutMillis(d.toMillis)
              case _ =>
                expected("a time of at least a second, such as 30m")
          case k if otherKeys.contains(k) =>
            FlowCheck.checkStageSetting(item)
            needs
          case k =>
            fail(
              s"Unknown setting '${k}' of a shell command. Use one of ${(needKeys ++ otherKeys)
                  .mkString(", ")}",
              item.span
            )
        end match
      }

  private val Size = """(?i)\s*(\d{1,12})\s*(k|m|g|t)?b?\s*""".r

  /** A size in bytes, in powers of 1024 as in `wvlet server job submit --memory` */
  private def sizeOf(s: String): Option[Long] =
    s match
      case Size(n, unit) =>
        val power = Option(unit).map(u => "kmgt".indexOf(u.toLowerCase) + 1).getOrElse(0)
        Some(BigInt(n) * BigInt(1024).pow(power)).filter(b => b > 0 && b.isValidLong).map(_.toLong)
      case _ =>
        None

  /** Without `for each` there are no rows, so a name is a parameter of the flow or a mistake */
  private def checkNames(body: FlowShell, known: Set[String])(using ctx: Context): Unit = holesOf(
    body
  ).foreach { hole =>
    val functions = java.util.IdentityHashMap[Expression, Unit]()
    hole.traverseExpressions {
      case f: FunctionApply =>
        functions.put(f.base, ())
      case d: DotRef =>
        functions.put(d.name, ())
    }
    hole.traverseExpressions {
      case c: ContextInputRef =>
        fail("_ needs a `for each`, whose rows it reads", c.span)
      case i: Identifier
          if !i.dataType.isResolved && !functions.containsKey(i) && !known(i.leafName) =>
        fail(s"${i.leafName} is not a parameter of the flow", i.span)
    }
  }

  private def fail(message: String, span: Span)(using ctx: Context): Nothing =
    throw StatusCode.SYNTAX_ERROR.newException(message, ctx.sourceLocationAt(span))

end ShellStage
