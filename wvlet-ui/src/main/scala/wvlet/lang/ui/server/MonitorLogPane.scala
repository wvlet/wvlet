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

import org.scalajs.dom
import wvlet.lang.api.AnsiColor
import wvlet.lang.api.AnsiSpan
import wvlet.lang.api.v1.job.TaskLogPage
import wvlet.lang.api.v1.job.TaskLogRequest
import wvlet.lang.api.v1.monitor.MonitorLog
import wvlet.lang.api.v1.monitor.MonitorLogRequest
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize

import java.time.Instant
import scala.util.Try

/**
  * Where a log of the Machines view comes from
  */
enum LogTarget:
  /**
    * One that the monitor's collector fetches when it is asked to.
    *
    * @param isRunning
    *   whether the log can still grow
    * @param endedAt
    *   when the machine task ended. A log read earlier lacks its last lines
    */
  case Monitor(request: MonitorLogRequest, isRunning: Boolean, endedAt: Option[Long])

  /** That of a task of the server's queue, which its runner sends while it runs */
  case Queue(taskId: String)

/**
  * The log of one machine task or CI job of the Machines view, and the button that asks the
  * collector for it
  */
class MonitorLogPane(conn: ServerConnection, target: LogTarget):
  import MonitorLogPane.*

  private val runner = StatementRunner(conn, "wvlet-ui-machines")
  private val log    = Rx.variable(Option.empty[MonitorLog])
  private val error  = Rx.variable(Option.empty[String])
  private val asking = Rx.variable(false)

  private var isReading = false
  // What was read of the log of a queue's task, and whether there will be no more
  private var logged     = Option.empty[TaskLogPage]
  private val isComplete = Rx.variable(false)

  private def isPartial(l: MonitorLog): Boolean =
    target match
      case LogTarget.Monitor(_, _, endedAt) =>
        LogRequest.isPartial(l, endedAt)
      case LogTarget.Queue(_) =>
        !isComplete.get

  private def read: Rx[MonitorLog] =
    target match
      case LogTarget.Monitor(request, _, _) =>
        conn.rpc.MonitorApi.getLog(request)
      case LogTarget.Queue(id) =>
        conn
          .rpc
          .JobApi
          .getTaskLog(TaskLogRequest(id, offset = logged.map(_.nextOffset)))
          .map { p =>
            val before = logged.filter(_.nextOffset == p.offset)
            val all    = before.map(_.text).getOrElse("") + p.text
            val end    = all.takeRight(MaxLogChars)
            // Starts within a line, and maybe within an escape sequence
            val isPart = before.isEmpty && p.offset > 0 || end.length < all.length
            val next   = end.indexOf('\n') + 1
            val text   =
              if isPart && next < end.length then
                end.drop(next)
              else
                end
            val isCut = isPart || before.exists(_.offset > 0)
            // The offset tells from here on only whether the beginning is missing
            logged = Some(
              p.copy(
                text = text,
                offset =
                  if isCut then
                    1
                  else
                    0
              )
            )
            isComplete := p.state.exists(_.isFinished) && p.nextOffset >= p.size
            MonitorLog("stored", truncated = isCut, text = text)
          }

  /** Reads the log again, unless it is complete. Called every few seconds */
  def refresh(): Unit =
    val isSettled = log
      .get
      .exists(l => l.state == "missing" || l.state == "stored" && !isPartial(l))
    if !isReading && !isSettled then
      isReading = true
      read
        .map { l =>
          isReading = false
          error := None
          if !log.get.contains(l) then
            show(l)
        }
        .recover { case e: Throwable =>
          isReading = false
          error := Some(conn.errorMessage(e))
        }
        .run()

  private def box: Option[dom.Element] = Option(dom.document.querySelector(".wv-mlog__lines"))

  /** Draws a log at its first error or its end, and a newer one where the reader was */
  private def show(l: MonitorLog): Unit =
    val before = box.map(b => (b.scrollTop, b.scrollHeight - b.scrollTop - b.clientHeight < 8))
    log := Some(l)
    dom
      .window
      .setTimeout(
        () =>
          box.foreach { b =>
            before match
              case Some((top, false)) =>
                b.scrollTop = top
              case Some(_) =>
                b.scrollTop = b.scrollHeight
              case None =>
                b.scrollTop = b.scrollHeight
                toFirstError()
          },
        0
      )

  private def toFirstError(): Unit =
    for
      b <- box
      e <- Option(b.querySelector(".wv-mlog__line--bad"))
    do
      val offset = e.getBoundingClientRect().top - b.getBoundingClientRect().top
      b.scrollTop = b.scrollTop + offset - b.clientHeight / 3

  private def ask(request: MonitorLogRequest): Unit =
    asking := true
    runner.run(LogRequest.statement(request, System.currentTimeMillis())) {
      case Left(e) =>
        asking := false
        error  := Some(s"The log can’t be asked for: ${e}")
      case Right(_) =>
        asking := false
        error  := None
        show(log.get.getOrElse(MonitorLog("requested")).copy(state = "requested"))
    }

  private def status(l: MonitorLog): RxElement =
    target match
      case LogTarget.Monitor(request, isRunning, _) =>
        monitorStatus(l, request, isRunning)
      case LogTarget.Queue(_) if l.text.nonEmpty =>
        span()
      case LogTarget.Queue(_) =>
        isComplete.map {
          case true =>
            p(cls -> "wv-note", "The task printed nothing.")
          case false =>
            p(cls -> "wv-note", role -> "status", "The task has printed nothing yet.")
        }

  private def monitorStatus(
      l: MonitorLog,
      request: MonitorLogRequest,
      isRunning: Boolean
  ): RxElement =
    def askButton(label: String): RxElement = asking.map(a =>
      Button(label).withSize(ButtonSize.Small).withDisabled(a).onClick(() => ask(request))
    )
    val hidden = l.missing.filter(_.contains("_log"))
    if hidden.nonEmpty then
      p(cls -> "wv-note", s"You can’t read ${hidden.mkString(" and ")}, so the log may exist.")
    else
      val why = l.error.map(e => s" ${e.capitalize}.").getOrElse("")
      l.state match
        case "none" =>
          p(cls -> "wv-note", "This log isn’t stored yet. ", askButton("Get the log"))
        case "requested" =>
          p(cls -> "wv-note", role -> "status", s"The log is being fetched…${why}")
        case "missing" =>
          p(cls -> "wv-note", s"There is no log.${why}")
        case _ if isPartial(l) =>
          p(
            cls -> "wv-note",
            "This log was read before the task ended. ",
            askButton("Get the rest")
          )
        case _ if isRunning =>
          p(
            cls -> "wv-note",
            l.fetchedAt.map(t => s"As of ${Fmt.clock(Instant.ofEpochMilli(t))}. ").getOrElse(""),
            askButton("Get newer lines")
          )
        case _ =>
          span()

  end monitorStatus

  private def lineTime(l: LogLine): String = l
    .at
    .flatMap(t => Try(Fmt.clock(Instant.parse(t))).toOption)
    .getOrElse("")

  // Colors come from numbers only, as the output of a command isn't trusted
  private def styled(s: AnsiSpan): RxElement =
    def color(kind: String, c: Option[AnsiColor]): (Option[String], Option[String]) =
      c match
        case Some(AnsiColor.Named(i)) =>
          (Some(s"wv-ansi--${kind}"), Some(s"--wv-ansi-${kind}: var(--wv-ansi-${i})"))
        case Some(AnsiColor.Rgb(r, g, b)) =>
          (
            Some(s"wv-ansi--${kind} wv-ansi--${kind}-rgb"),
            Some(s"--wv-ansi-${kind}: rgb(${r} ${g} ${b})")
          )
        case None =>
          (None, None)
    val (fgClass, fg) = color("fg", s.style.color)
    val (bgClass, bg) = color("bg", s.style.background)
    val classes       =
      Seq(
        fgClass,
        bgClass,
        Option.when(s.style.bold)("wv-ansi--bold"),
        Option.when(s.style.dim)("wv-ansi--dim"),
        Option.when(s.style.italic)("wv-ansi--italic"),
        Option.when(s.style.underline)("wv-ansi--underline")
      ).flatten
    val colors = Seq(fg, bg).flatten
    if classes.isEmpty then
      span(s.text)
    else if colors.isEmpty then
      span(cls -> classes.mkString(" "), s.text)
    else
      span(cls -> classes.mkString(" "), styleAttr -> colors.mkString("; "), s.text)

  end styled

  private def text(l: MonitorLog): RxElement =
    val all    = LogLine.parse(l.text)
    val lines  = all.takeRight(MaxLines)
    val errors = lines.count(_.isError)
    val timed  = lines.exists(_.at.isDefined)
    val isCut  = l.truncated || all.size > lines.size
    div(
      cls -> "wv-mlog",
      div(
        cls -> "wv-mlog__bar",
        if errors > 0 then
          Button(s"First of ${errors} error ${Attention.plural(errors, "line", "lines")}")
            .withSize(ButtonSize.Small)
            .onClick(() => toFirstError())
        else
          span(cls -> "wv-muted", "No error lines")
        ,
        if isCut then
          span(cls -> "wv-muted", "Only the end of the log is here.")
        else
          span()
      ),
      div(
        cls       -> "wv-mlog__lines",
        tabindex  -> "0",
        role      -> "region",
        ariaLabel -> "Log",
        lines
          .zip(LogLine.styled(lines, MaxSpans))
          .map((line, isStyled) =>
            div(
              cls -> (
                if line.isError then
                  "wv-mlog__line wv-mlog__line--bad"
                else
                  "wv-mlog__line"
              ),
              if timed then
                span(cls -> "wv-mlog__time", lineTime(line))
              else
                span()
              ,
              if isStyled then
                span(cls -> "wv-mlog__text", line.spans.map(styled))
              else
                span(cls -> "wv-mlog__text", line.text)
            )
          )
      )
    )

  end text

  private def failedSteps(l: MonitorLog): RxElement =
    val failed = l.steps.filter(_.conclusion == "failure").map(_.name)
    if failed.isEmpty then
      span()
    else
      p(cls -> "wv-mlog__step", s"Failed at: ${failed.mkString(", ")}")

  def render: RxElement = div(
    cls -> "wv-mlog__pane",
    Widgets.errorLine(error),
    log.map {
      case None =>
        p(cls -> "wv-note", role -> "status", "Reading the log…")
      case Some(l) =>
        div(
          cls -> "wv-mlog__pane",
          failedSteps(l),
          status(l),
          if l.text.isEmpty then
            span()
          else
            text(l)
        )
    }
  )

end MonitorLogPane

object MonitorLogPane:
  /** The lines drawn at once, the last ones of a longer log */
  private val MaxLines = 3000

  /** The parts of lines drawn in their own style at once */
  private val MaxSpans = 20000

  /** The end that is kept of the log of a task that runs */
  private val MaxLogChars = 256 * 1024
