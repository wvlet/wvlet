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
package wvlet.lang.compiler.udf

import wvlet.lang.api.StatusCode

/**
  * Which user code (user-defined functions) queries of this process may run
  *
  * @param enabled
  *   the master switch for every user-defined function, host-registered ones included: on for the
  *   command line and the language bindings, off for a server
  */
case class UdfPolicy(enabled: Boolean = true):
  def withEnabled(enabled: Boolean): UdfPolicy = copy(enabled = enabled)

  /** A policy allowing only what both this and `other` allow */
  def stricter(other: UdfPolicy): UdfPolicy = UdfPolicy(enabled = enabled && other.enabled)

object UdfPolicy:
  /** For a process running its own user's code: the command line and the language bindings */
  val default: UdfPolicy = UdfPolicy()

  /** For a server, which runs queries of others */
  val server: UdfPolicy = UdfPolicy(enabled = false)

  @volatile
  private var processPolicy: UdfPolicy = default

  /** The policy in effect */
  def current: UdfPolicy = processPolicy

  /**
    * Make the process's policy at least as strict as `p`, as a server does at startup before any
    * query runs. Nothing loosens it again, so a session or a query can't undo it
    */
  def restrictProcess(p: UdfPolicy): Unit = synchronized {
    processPolicy = processPolicy.stricter(p)
  }

  /** Reset the process's policy, for tests only */
  private[lang] def resetProcessPolicyForTest(p: UdfPolicy = default): Unit = synchronized {
    processPolicy = p
  }

  /** Fail with PERMISSION_DENIED when this process runs no user-defined function */
  def checkEnabled(functionName: String): Unit =
    if !processPolicy.enabled then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(
          s"User-defined function ${functionName} is not allowed: user-defined functions are " +
            "disabled in this process (udf.enabled = false)"
        )

end UdfPolicy
