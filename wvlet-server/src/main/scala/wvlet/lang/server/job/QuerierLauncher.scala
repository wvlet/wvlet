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
package wvlet.lang.server.job

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.job.TaskAttempt

/**
  * One launch of a querier.
  *
  * @param id
  *   an id of the launch, with which the querier's `runnerId` begins
  * @param code
  *   what the querier shows to the server to claim the launch. It is good once, and until the
  *   querier should have started its task
  * @param seconds
  *   how long the querier has to start its task. Later it is refused
  */
case class QuerierLaunch(attempt: TaskAttempt, id: String, code: String, seconds: Long):
  // Logs must not hold the code
  override def toString: String = s"launch ${id} of ${attempt.jobId}/${attempt.attemptId}"

/**
  * What a launcher knows of the queriers it started for one attempt.
  *
  * @param alive
  *   how many run, or are on their way
  * @param ended
  *   why the others ended, by the id of the launch. A querier starts its task with the `runnerId`
  *   `<launch id>.<an id of its process>`
  */
case class LaunchedQueriers(alive: Int, ended: Map[String, String] = Map.empty)

/**
  * Starts the processes (queriers) of one pool, one for each task. [[MachineTasks]] decides when,
  * and calls it from several threads, never under its lock.
  *
  * A launch may start no process, a late one, or several: the server lets only one of them run the
  * command. An implementation passes a querier the ids of the attempt and never the command, so
  * that no command shows up in process lists or in the records of a cloud service
  */
trait QuerierLauncher:
  /**
    * Whether others can read the code of a launch on its way to the querier. Then a second process
    * that shows it means that the first one may be a stranger, and the launch is given up
    */
  def showsCode: Boolean

  /**
    * Asks for a querier of an attempt, and returns what will run it, if that has a name that
    * outlives this server. It fails with a message for the user if none will come
    */
  def launch(launch: QuerierLaunch): Option[String]

  /**
    * The queriers of attempts, as far as this process knows them. Those that a server before this
    * one started may be left out
    */
  def check(attempts: Seq[TaskAttempt]): Map[TaskAttempt, LaunchedQueriers]

  /**
    * Stops the queriers of an attempt that the server is done with, and forgets them. An unknown
    * one is no error
    *
    * @param hasReported
    *   whether the task ended with its querier's report, so that the querier ends by itself
    */
  def stop(attempt: TaskAttempt, hasReported: Boolean): Unit

end QuerierLauncher

/** The launchers of the pools in the machines file */
case class QuerierLaunchers(byPool: Map[String, QuerierLauncher] = Map.empty)

object QuerierLaunchers:

  /**
    * @param serverUrl
    *   where queriers on this host reach the server
    * @param jobsDir
    *   the folder of the job store, for what the queriers print
    * @param ownAccount
    *   the account of the server, which commands must not run under
    */
  def of(
      config: MachineConfig,
      serverUrl: String,
      jobsDir: String,
      ownAccount: String = System.getProperty("user.name")
  ): QuerierLaunchers = QuerierLaunchers(
    config
      .pools
      .map { (name, pool) =>
        name -> {
          pool.launcher match
            case c: LocalLauncherConfig =>
              if c.account == ownAccount then
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(
                    s"Pool '${name}' would run commands as ${ownAccount}, the server's own account, " +
                      "which can read its keys and jobs. Name another account, and a command that " +
                      s"switches to it, such as sudo -n -u ${name}"
                  )
              LocalQuerierLauncher(name, c, serverUrl, s"${jobsDir}/queriers/${name}")
        }
      }
  )

end QuerierLaunchers
