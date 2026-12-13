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
package wvlet.lang.engine.udf

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.model.expr.UdfScript

/** Scala.js starts no processes, so it runs no script function */
trait ScriptFunctionsCompatImpl extends ScriptFunctionsCompat:
  def newScriptFunctions(): ScriptFunctions =
    new ScriptFunctions:
      def function(
          name: String,
          script: UdfScript,
          returnType: String,
          columns: Seq[UserFunctionParam]
      ): UserFunction =
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Script function ${name} can't run here: this platform starts no process")

      def close(): Unit                  = ()
      def close(scope: QueryToken): Unit = ()

  // No script runs here, so no write can plant one
  def checkSaveTarget(path: String): Unit = ()
