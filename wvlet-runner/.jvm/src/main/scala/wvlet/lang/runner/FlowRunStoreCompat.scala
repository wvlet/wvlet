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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowRunStore.*

import java.nio.file.Path

/** Opens the run stores of the JVM */
private[runner] trait FlowRunStoreCompat:
  /**
    * Create the run store of the given work environment. The store type defaults to the file store
    * and can be overridden with the WVLET_FLOW_STORE environment variable
    */
  def forWorkEnv(workEnv: WorkEnv): FlowRunStore = ofType(
    sys.env.getOrElse(STORE_TYPE_ENV, STORE_TYPE_FILE),
    workEnv
  )

  /**
    * Create a run store of the given type (file, sqlite, postgres, or lstore) under the work
    * environment
    */
  def ofType(storeType: String, workEnv: WorkEnv): FlowRunStore = ofType(
    storeType,
    Path.of(workEnv.targetFolder, "flow-runs")
  )

  /**
    * The run store in the given folder, of the type WVLET_FLOW_STORE selects. A Postgres or lstore
    * store is the shared one its environment variables name, wherever it is opened
    */
  def inFolder(dir: Path): FlowRunStore = ofType(
    sys.env.getOrElse(STORE_TYPE_ENV, STORE_TYPE_FILE),
    dir
  )

  /**
    * Create a run store of the given type (file, sqlite, postgres, or lstore) in the given folder
    */
  def ofType(storeType: String, dir: Path): FlowRunStore =
    storeType match
      case STORE_TYPE_FILE =>
        FlowRunRegistry(dir)
      case STORE_TYPE_SQLITE =>
        SQLiteFlowRunStore(dir.resolve("registry.db"))
      case STORE_TYPE_POSTGRES =>
        // Connection settings come from WVLET_FLOW_STORE_PG_* environment variables only, so
        // that credentials never appear in the process list
        PostgresFlowRunStore.fromEnv()
      case STORE_TYPE_LSTORE =>
        LogFlowRunStore.fromEnv()
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Unknown flow run store type: ${other}. Use file, sqlite, postgres, or lstore"
          )

end FlowRunStoreCompat
