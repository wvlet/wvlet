package wvlet.lang.server

import wvlet.lang.access.Principal
import wvlet.lang.runner.WvletScriptRunner

extension (sessions: ScriptRunnerSessions)
  /** The runner of a session, which may be evicted while a test uses it */
  def runnerFor(
      sessionId: Option[String],
      profileName: Option[String] = None,
      principal: Principal = Principal.admin
  ): WvletScriptRunner = sessions.withRunner(sessionId, profileName, principal)(identity)
