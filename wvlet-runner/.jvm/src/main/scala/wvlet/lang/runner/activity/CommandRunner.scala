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
package wvlet.lang.runner.activity

import wvlet.lang.compiler.transform.ShellNeeds

import java.time.Instant

/**
  * A command of an `sh"..."` stage
  *
  * @param script
  *   what the shell runs, with the values in variables
  * @param text
  *   the command with its values pasted in, for checks that look for secrets. Never to be run
  * @param origin
  *   where it comes from, for people who see it run
  */
case class StageCommand(script: String, text: String, origin: CommandOrigin = CommandOrigin())

/**
  * The stage a command belongs to
  *
  * @param item
  *   the key of its row, in a stage with `for each`
  */
case class CommandOrigin(flow: String = "", stage: String = "", item: Option[String] = None)

/** Where and how the attempt of a command ran */
case class CommandOutcome(
    jobId: String,
    machine: Option[String] = None,
    exitCode: Option[Int] = None,
    startedAt: Option[Instant] = None,
    endedAt: Option[Instant] = None
)

object CommandRunner:
  /** Where the result of a command has what it wrote to `$WVLET_OUTPUT` */
  val OutputKey: String = "output"

/** Runs the commands of `sh"..."` stages on machines, for one user. Only a server has machines */
trait CommandRunner:
  /** Whether the user may run commands where these needs allow it */
  def isAllowed(needs: ShellNeeds): Boolean

  /** An executor for the commands of one stage, which are given by item key */
  def executorOf(commands: Map[String, StageCommand], needs: ShellNeeds): ActivityExecutor

  /**
    * The result of an attempt that has ended, if it is known. Waits for one that is being canceled
    */
  def resultOf(attemptId: String): Option[ActivityResult]

  /** Stops an attempt that no executor waits for. Nothing happens if it isn't known or has ended */
  def cancel(attemptId: String): Unit

  /** What is known of an attempt; None if it was never submitted */
  def outcomeOf(attemptId: String): Option[CommandOutcome]
