package wvlet.lang.server

import wvlet.lang.access.Principal
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.WvletScriptRunner

extension (sessions: ScriptRunnerSessions)
  /** The runner of a session, which may be evicted while a test uses it */
  def runnerFor(
      sessionId: Option[String],
      profileName: Option[String] = None,
      principal: Principal = Principal.admin
  ): WvletScriptRunner = sessions.withRunner(sessionId, profileName, principal)(identity)

extension (result: QueryResult)
  /** The rows of the last statement as lines of TSV. Throws the first error of any statement */
  def rowsOfLast: Seq[String] =
    result.getAllErrors.headOption.foreach(e => throw e)
    val last =
      result match
        case l: QueryResultList if l.list.nonEmpty =>
          l.list.last
        case other =>
          other
    last.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toSeq
