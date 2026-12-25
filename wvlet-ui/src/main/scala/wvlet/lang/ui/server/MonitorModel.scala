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
package wvlet.lang.ui.server

import wvlet.lang.api.AnsiReader
import wvlet.lang.api.AnsiSpan
import wvlet.lang.api.v1.monitor.CiJob
import wvlet.lang.api.v1.monitor.CiRun
import wvlet.lang.api.v1.monitor.LoadPoint
import wvlet.lang.api.v1.monitor.MachineLoad
import wvlet.lang.api.v1.monitor.MachineTask
import wvlet.lang.api.v1.monitor.MonitorApi
import wvlet.lang.api.v1.monitor.MonitorLog
import wvlet.lang.api.v1.monitor.MonitorLogRequest
import wvlet.lang.api.v1.monitor.MonitorSource
import wvlet.lang.api.v1.monitor.MonitoredCi
import wvlet.lang.api.v1.monitor.MonitoredMachines

import scala.annotation.tailrec
import scala.scalajs.js.URIUtils

/** Whether the rows of a [[MonitorSource]] describe it now */
enum SourceHealth:
  case Fresh

  /** The collector tried and got no answer */
  case Unreachable(error: String)

  /** The collector itself has been silent since `lastWord`, so nothing is known */
  case Silent(lastWord: Option[Long])

object SourceHealth:
  // A machine is sampled every 10 s and CI every minute
  private val MachineSilenceMillis = 45_000L
  private val CiSilenceMillis      = 180_000L

  def of(s: MonitorSource, now: Long): SourceHealth =
    val limit =
      if s.kind == "ci" then
        CiSilenceMillis
      else
        MachineSilenceMillis
    val lastWord = s.checkedAt.orElse(s.lastSeenAt)
    if lastWord.forall(now - _ > limit) then
      Silent(lastWord)
    else if !s.reachable then
      Unreachable(s.error.getOrElse("no answer"))
    else
      Fresh

/** What the Machines view has open, addressed by the URL */
enum MonitorSelection:
  case Task(id: String)
  case Job(id: Long)
  case Change(key: String)

  def path: String =
    this match
      case Task(id) =>
        s"task/${URIUtils.encodeURIComponent(id)}"
      case Job(id) =>
        s"job/${id}"
      case Change(key) =>
        s"change/${URIUtils.encodeURIComponent(key)}"

object MonitorSelection:
  def parse(kind: String, id: String): Option[MonitorSelection] =
    kind match
      case "task" =>
        Some(Task(URIUtils.decodeURIComponent(id)))
      case "job" =>
        id.toLongOption.map(Job(_))
      case "change" =>
        Some(Change(URIUtils.decodeURIComponent(id)))
      case _ =>
        None

/** The load of a machine in a window: runs of points, and the times that nothing recorded */
case class LoadCurve(runs: Seq[Seq[LoadPoint]], gaps: Seq[(Long, Long)])

object LoadCurve:
  // A sample or two may be late
  private val MinGapMillis = 45_000L

  def of(points: Seq[LoadPoint], w: TimeWindow, pointMillis: Long): LoadCurve =
    val limit = (pointMillis * 3).max(MinGapMillis)
    val runs  =
      points
        .filter(p => p.cpuPercent.isDefined && p.at >= w.from && p.at <= w.to)
        .sortBy(_.at)
        .foldLeft(List.empty[Vector[LoadPoint]]) {
          case (last :: before, p) if p.at - last.last.at <= limit =>
            (last :+ p) :: before
          case (before, p) =>
            Vector(p) :: before
        }
        .reverse
    val starts = runs.map(_.head.at) :+ w.to
    val ends   = w.from +: runs.map(_.last.at)
    LoadCurve(runs, ends.zip(starts).filter((from, to) => to - from > limit))

/** A machine as last recorded. Unless `health` is fresh, its tasks are those of an earlier time */
case class MachineNow(
    source: MonitorSource,
    health: SourceHealth,
    load: Option[MachineLoad],
    running: Seq[MachineTask],
    waiting: Seq[MachineTask],
    ended: Seq[MachineTask],
    points: Seq[LoadPoint],
    tasksHidden: Boolean
):
  def name: String = source.name

  /** Whether this isn't a machine, but holds the tasks of the queue that may run on any */
  def isAny: Boolean = name == MachineQueue.AnyMachine

  /** How a sentence calls it */
  def title: String =
    if isAny then
      "any machine"
    else
      name

  def isFresh: Boolean = health == SourceHealth.Fresh
  def cpus: Int        = source.cpus.getOrElse(0)

  /** The cores in use now */
  def cores: Option[Double] = load.flatMap(_.cpuPercent).filter(_ => cpus > 0).map(_ * cpus / 100)

  /** What runs now, as far as it is known: the server itself knows the tasks of its queue */
  def runningNow: Seq[MachineTask] = known(running)
  def waitingNow: Seq[MachineTask] = known(waiting)

  private def known(tasks: Seq[MachineTask]): Seq[MachineTask] =
    if isFresh then
      tasks
    else
      tasks.filter(_.kind == MachineQueue.Kind)

  /** Until when the tasks here are known */
  def knownUntil(now: Long): Long =
    if isFresh then
      now
    else
      source.lastSeenAt.getOrElse(0L)

end MachineNow

object MachineNow:
  /** The machines by name, so that they keep their place on the page, and any machine last */
  def of(m: MonitoredMachines, now: Long): Seq[MachineNow] = m
    .sources
    .sortBy(s => (s.name == MachineQueue.AnyMachine, s.name))
    .map { s =>
      val tasks             = m.tasks.filter(_.host == s.name)
      def in(state: String) = tasks.filter(_.state == state)
      MachineNow(
        s,
        SourceHealth.of(s, now),
        m.loads.find(_.host == s.name),
        running = in("running").sortBy(_.startedAt.getOrElse(0L)),
        waiting = in("waiting").sortBy(_.queuedAt.getOrElse(0L)),
        ended = in("ended"),
        points = m.points.filter(_.host == s.name),
        tasksHidden = m.missing.contains("tasks")
      )
    }

  /** The state of all machines in a sentence */
  def headline(ms: Seq[MachineNow]): String =
    val unknown = ms.filterNot(m => m.isFresh || m.isAny)
    val waiting = ms.filter(_.waiting.nonEmpty)
    if unknown.nonEmpty then
      s"${unknown.map(_.name).mkString(" and ")} can’t be seen now."
    else if ms.exists(_.tasksHidden) then
      "The tasks of the machines aren’t shown to you."
    else if waiting.isEmpty then
      "Nothing waits for a machine."
    else
      val most = waiting.maxBy(_.waiting.size)
      val n    = waiting.map(_.waiting.size).sum
      val what = s"${n} ${Attention.plural(n, "task waits", "tasks wait")}"
      if waiting.size > 1 then
        s"${what} for ${waiting.init.map(_.title).mkString(", ")} and ${waiting.last.title}."
      else
        s"${what} for ${most.title}${most
            .cores
            .map(c => s", which uses ${Fmt.cores(c)} of its ${most.cpus} cores")
            .getOrElse("")}."

end MachineNow

/**
  * Which tasks the reader looks for
  *
  * @param text
  *   what the name or a label contains, in any case
  * @param label
  *   a label that a task must have as it is
  */
case class TaskFilter(text: String = "", label: Option[(String, String)] = None):
  def withText(text: String): TaskFilter                = copy(text = text)
  def withLabel(key: String, value: String): TaskFilter = copy(label = Some(key -> value))
  def noLabel(): TaskFilter                             = copy(label = None)

  def isEmpty: Boolean = text.isBlank && label.isEmpty

  def accepts(t: MachineTask): Boolean =
    label.forall((k, v) => t.labels.get(k).exists(TaskLabel.isSame(k, v, _))) && (
      text.isBlank || {
        val wanted = text.trim.toLowerCase
        (TaskText.name(t) +: t.labels.toSeq.flatMap(TaskLabel.searched(_, _))).exists(
          _.toLowerCase.contains(wanted)
        )
      }
    )

  /** The first `n` of `tasks` in their order, but none that is accepted left out for another */
  def first(n: Int, tasks: Seq[MachineTask]): Seq[MachineTask] =
    if isEmpty || tasks.size <= n then
      tasks.take(n)
    else
      val (found, others) = tasks.partition(accepts)
      val ids             = (found ++ others).take(n).map(_.id).toSet
      tasks.filter(t => ids.contains(t.id))

end TaskFilter

/** Pages of GitHub. The parts of an address come from labels and tables, so they are checked */
object GitHubPage:
  private val Repository  = """\w[\w.-]*/(?!\.{1,2}(?:#|$))[\w.-]+"""
  private val PullRequest = s"""(${Repository})#(\\d{1,10})""".r

  def of(repository: String, path: String): Option[String] =
    Option.when(repository.matches(Repository))(s"https://github.com/${repository}/${path}")

  /**
    * The page of a pull request written as `org/repo#123`. A number alone doesn't tell where it is
    */
  def ofPullRequest(label: String): Option[String] =
    label match
      case PullRequest(repository, number) =>
        of(repository, s"pull/${number}")
      case _ =>
        None

end GitHubPage

/** How labels show on the page, where there is less room than for `key=value` */
object TaskLabel:
  val PullRequest = "pr"
  val Branch      = "branch"

  /** How a label shows without its key */
  def apply(key: String, value: String): String =
    if key == PullRequest then
      s"#${numberOf(value)}"
    else
      value

  // Of `org/repo#123`, `#123`, or `123`
  private def numberOf(pullRequest: String): String =
    if GitHubPage.ofPullRequest(pullRequest).isDefined then
      pullRequest.drop(pullRequest.indexOf('#') + 1)
    else
      pullRequest.stripPrefix("#")

  /** Whether two values of a label mean the same: a pull request may lack its repository */
  def isSame(key: String, a: String, b: String): Boolean =
    a == b ||
      key == PullRequest &&
      numberOf(a) == numberOf(b) && Seq(a, b).exists(GitHubPage.ofPullRequest(_).isEmpty)

  /** The texts by which people look for a label */
  def searched(key: String, value: String): Seq[String] =
    val shown = apply(key, value)
    Seq(s"${key}=${value}", shown) ++
      Option.when(key == PullRequest)(s"${key}=${shown.stripPrefix("#")}")

  /** The labels that tell whose work a task is, for a place with little room */
  def main(labels: Map[String, String]): Option[(String, String)] =
    Seq(PullRequest, Branch, "flow").flatMap(k => labels.get(k).map(k -> _)).headOption

  /**
    * `tasks` with the pull requests of their branches, as `org/repo#123`. A test run knows its
    * branch only, and CI knows the pull request of a branch. A number that a task came with and
    * that isn't the one of its branch stays without a repository
    */
  def withPullRequests(tasks: Seq[MachineTask], runs: Seq[CiRun]): Seq[MachineTask] =
    val ofBranches = runs
      .sortBy(_.runId)
      .filterNot(r => CiChange.SharedBranches.contains(r.branch))
      .flatMap(r => r.pr.map(n => (r.branch, r.repository, s"${r.repository}#${n}")))
      .groupBy(_._1)
      // A branch of this name in several repositories doesn't tell which one a task is about
      .collect {
        case (branch, found) if found.map(_._2).distinct.size == 1 =>
          branch -> found.last._3
      }
    tasks.map { t =>
      val ofBranch = t.labels.get(Branch).flatMap(ofBranches.get)
      val own      = t.labels.get(PullRequest).map(_.stripPrefix("#"))
      val known    = ofBranch.filter(b => own.forall(_ == numberOf(b)))
      known.orElse(own).fold(t)(pr => t.copy(labels = t.labels + (PullRequest -> pr)))
    }

end TaskLabel

/** Short names and reasons for the tasks of a machine */
object TaskText:
  private val TestOnly = """^(\w+)/testOnly\s+""".r

  // Commands that only run another one, with their options that take the next word
  private val Wrappers = Map(
    "timeout" -> Set("-s", "-k"),
    "nice"    -> Set("-n"),
    "env"     -> Set("-u", "-C"),
    "time"    -> Set("-f", "-o"),
    "stdbuf"  -> Set("-i", "-o", "-e"),
    "nohup"   -> Set.empty
  )

  // What a command of the queue does before the program it is about
  private val Preparations = Set("export", "cd", "source", ".", "set", "mkdir", "grep", "test", "[")

  // `A=1 B="x y" ` before a command
  private val Assignments =
    """^(?:[A-Za-z_]\w*=(?:"[^"]*"|'[^']*'|\$\([^)]*\)|\$(?!\()|[^\s"'$])*\s+)+(?=\S)""".r

  // The commands between `;`, `&&`, `||`, and line breaks, unless these are in quotes
  private val Steps = """(?:"[^"]*"|'[^']*'|&(?!&)|\|(?!\|)|[^;&|\n])+""".r

  private val TestRun = """^python3 \S*host\.py'? [0-9a-f]{40} refs/runs/\S+ ?(.*)$""".r

  private val Shells = Set("bash", "sh", "zsh", "python3", "python")

  private def program(word: String): String = word.split('/').lastOption.getOrElse(word)

  /** What a task is about, e.g. `engine-bench tpch` for `timeout 600 path/engine-bench tpch …` */
  def name(t: MachineTask): String = t.name.getOrElse(nameOfCommand(t))

  private def nameOfCommand(t: MachineTask): String =
    if t.kind == "remote-test" then
      testRun(t.command.stripPrefix("remote-test").trim.stripPrefix("'").stripSuffix("'").trim)
    else if t.kind == MachineQueue.Kind then
      t.command match
        case TestRun(args) =>
          testRun(args.replace("\\", ""))
        case command =>
          val steps = Steps
            .findAllIn(command)
            // The second character of `&&` and `||`
            .map(_.dropWhile(c => c == '&' || c == '|').trim)
            .toSeq
            .filter(_.nonEmpty)
            .map(Assignments.replaceFirstIn(_, ""))
          val about = steps
            .find(s => s.contains('|') || !Preparations.contains(s.takeWhile(!_.isWhitespace)))
            .getOrElse(command)
          nameOfCommand(t.copy(kind = "lock", command = about))
    else if MachineQueue.supervised(t).isDefined then
      "A task of the queue"
    else
      val words = unwrap(t.command.split("\\s+").toList.filter(_.nonEmpty))
      words match
        case java :: rest if program(java) == "java" =>
          javaProgram(rest).getOrElse("java")
        case head :: rest =>
          (program(head) :: rest.find(!_.startsWith("-")).toList).mkString(" ")
        case Nil =>
          "Unknown command"

  private def testRun(args: String): String =
    if args.isEmpty then
      "Tests"
    else if args.startsWith("--full") then
      "All tests"
    else
      s"Tests ${TestOnly.replaceFirstIn(args, "").replace("*", "")}".trim

  /** The main class or jar with its first argument, e.g. `CdpBench sweep` */
  @tailrec
  private def javaProgram(args: List[String]): Option[String] =
    args match
      case ("-cp" | "-classpath" | "--class-path") :: _ :: rest =>
        javaProgram(rest)
      case "-jar" :: jar :: rest =>
        Some((program(jar) :: rest.find(!_.startsWith("-")).toList).mkString(" "))
      case option :: rest if option.startsWith("-") =>
        javaProgram(rest)
      case main :: rest =>
        Some(
          (main.split('.').lastOption.getOrElse(main) :: rest.find(!_.startsWith("-")).toList)
            .mkString(" ")
        )
      case Nil =>
        None

  @tailrec
  private def dropOptions(args: List[String], withValue: Set[String]): List[String] =
    args match
      case option :: _ :: rest if withValue.contains(option) =>
        dropOptions(rest, withValue)
      case a :: rest
          if a.startsWith("-") || a.matches("""\d+(\.\d+)?[smhd]?""") || a.matches("""\w+=.*""") =>
        dropOptions(rest, withValue)
      case _ =>
        args

  private def unwrap(words: List[String]): List[String] =
    words match
      case w :: rest if Wrappers.contains(program(w)) =>
        val inner = dropOptions(rest, Wrappers(program(w)))
        if inner.isEmpty then
          words
        else
          unwrap(inner)
      case w :: script :: rest if Shells.contains(program(w)) && !script.startsWith("-") =>
        script :: rest
      case _ =>
        words

  /** The folder a task runs in, which tells whose work it is */
  def place(t: MachineTask): String = t
    .folder
    .flatMap(_.split('/').filter(_.nonEmpty).lastOption)
    .getOrElse(t.kind)

  def isExclusive(t: MachineTask): Boolean = t.mode == "exclusive"

  /** Why `t` waits, given what runs on its machine */
  def whyWaiting(t: MachineTask, running: Seq[MachineTask]): String =
    if t.kind == MachineQueue.Kind then
      s"Waits because ${t.waitsFor.getOrElse("it has just been submitted")}."
    else
      whyLocked(t, running)

  private def whyLocked(t: MachineTask, running: Seq[MachineTask]): String =
    val need =
      if isExclusive(t) then
        "It needs the machine alone"
      else
        "It can share the machine"
    running.find(isExclusive) match
      case Some(holder) =>
        s"${need}, and ${name(holder)} holds it alone."
      case None if isExclusive(t) && running.size == 1 =>
        s"${need}, and ${name(running.head)} runs."
      case None if isExclusive(t) && running.nonEmpty =>
        s"${need}, and ${running.size} tasks run."
      case None =>
        s"${need}, and waits for ${t.waitsFor.getOrElse("its turn")}."

  /**
    * The cores in use on average while `t` ran, by everything on its machine. None if no load was
    * recorded in that time
    */
  def coresUsed(t: MachineTask, points: Seq[LoadPoint], cpus: Int): Option[Double] = t
    .startedAt
    .flatMap { from =>
      val during = points
        .filter(p => p.host == t.host && p.at >= from && t.endedAt.forall(p.at <= _))
        .flatMap(_.cpuPercent)
      Option.when(during.nonEmpty)(during.sum / during.size * cpus / 100)
    }

end TaskText

/** The CI jobs of one change: a branch, or a commit of a shared branch */
case class CiChange(key: String, title: String, branch: String, pr: Option[Int], jobs: Seq[CiJob]):
  def isLive: Boolean    = jobs.exists(_.state != "ended")
  def failed: Seq[CiJob] = jobs.filter(CiChange.isFailed)
  def lastMillis: Long   = jobs
    .flatMap(j => j.endedAt.orElse(j.startedAt).orElse(j.queuedAt))
    .maxOption
    .getOrElse(0L)

object CiChange:
  private[server] val SharedBranches = Set("main", "develop")
  private val Prefix                 = """^(feature|fix|internal|doc|deps):\s*""".r

  def isFailed(j: CiJob): Boolean = j.conclusion == "failure" || j.conclusion == "timed_out"

  /** Changes with jobs: those with unfinished jobs first, then the one that ended last */
  def of(ci: MonitoredCi): Seq[CiChange] =
    val runs                    = ci.runs.map(r => r.runId -> r).toMap
    def keyOf(r: CiRun): String =
      if SharedBranches.contains(r.branch) then
        s"${r.branch}@${r.commitSha}"
      else
        r.branch
    // Runs that a person or a schedule started carry only the workflow's name
    def titleOf(r: CiRun): Option[String] =
      Option.when(r.title.nonEmpty && r.title != r.workflow)(Prefix.replaceFirstIn(r.title, ""))
    val byKey = ci.runs.groupBy(keyOf)
    ci.jobs
      .flatMap(j => runs.get(j.runId).map(r => keyOf(r) -> j))
      .groupMap(_._1)(_._2)
      .toSeq
      .map { (key, jobs) =>
        val rs = byKey(key).sortBy(-_.runId)
        CiChange(
          key,
          title = rs.flatMap(titleOf).headOption.getOrElse(rs.head.workflow),
          branch = rs.head.branch,
          pr = rs.flatMap(_.pr).headOption,
          jobs = jobs.sortBy(j => (j.queuedAt.getOrElse(0L), j.jobId))
        )
      }
      .sortBy(c => (!c.isLive, -c.lastMillis, c.key))

end CiChange

object LogRequest:
  /** Whether a stored log was read before its task ended, so that the last lines are missing */
  def isPartial(log: MonitorLog, taskEndedAt: Option[Long]): Boolean =
    log.state == "stored" && taskEndedAt.exists(end => log.fetchedAt.forall(_ < end))

  /**
    * The statement that asks the collector for a log. It changes only the request, so that what is
    * stored stays readable meanwhile
    */
  def statement(log: MonitorLogRequest, now: Long): String =
    val (table, key, id) =
      log.taskId match
        case Some(t) =>
          ("task_logs", "task_id", s"'${t.replace("'", "''")}'")
        case None =>
          ("ci_logs", "job_id", log.jobId.getOrElse(0L).toString)
    s"append to ${MonitorApi.ConnectorName}.${table} on ${key} " +
      s"{ from [[${id}, 'requested', ${now}]] as t(${key}, state, requested_at) }"

/** A line of a log. `at` is the time the runner wrote in front of it */
case class LogLine(at: Option[String], spans: List[AnsiSpan], isError: Boolean):
  def text: String = AnsiReader.plainText(spans)

object LogLine:
  private val Stamped = """(?s)^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?Z ?(.*)$""".r
  private val Command = """^##\[(\w+)\]""".r
  private val Error   = """\[error\]|^Error: |\bFAILED\b|^\*\*\* |^\S*(Exception|Error): """.r

  /** The lines of a log that aren't empty */
  def parse(log: String): Seq[LogLine] =
    val reader = AnsiReader()
    log
      .stripPrefix("\uFEFF")
      // Not `linesIterator`, which also ends a line at a carriage return
      .split('\n')
      .iterator
      .map {
        case Stamped(at, text) =>
          (Some(s"${at}Z"), text)
        case text =>
          (None, text)
      }
      .map { (at, line) =>
        val spans = reader.read(line)
        val text  = AnsiReader.plainText(spans)
        val shown =
          Command.findFirstMatchIn(text) match
            case Some(m) if m.group(1) == "error" =>
              AnsiSpan("Error: ") :: dropChars(spans, m.end)
            case Some(m) =>
              dropChars(spans, m.end)
            case None =>
              spans
        LogLine(at, shown, Error.findFirstIn(AnsiReader.plainText(shown)).isDefined)
      }
      .filter(_.text.nonEmpty)
      .toSeq

  end parse

  /**
    * Which lines are drawn with their styles: the last ones that have at most `max` parts together.
    * A page can't draw a log that changes its color at every character
    */
  def styled(lines: Seq[LogLine], max: Int): Seq[Boolean] = lines
    .scanRight(0)((l, n) => n + l.spans.size)
    .init
    .map(_ <= max)

  private def dropChars(spans: List[AnsiSpan], n: Int): List[AnsiSpan] =
    spans match
      case s :: rest if n >= s.text.length =>
        dropChars(rest, n - s.text.length)
      case s :: rest if n > 0 =>
        s.copy(text = s.text.drop(n)) :: rest
      case _ =>
        spans

end LogLine
