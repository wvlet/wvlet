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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.WvletEngine
import wvlet.lang.test.Eventually
import wvlet.uni.test.UniTest

import java.io.File

/** What the tests of clusters share */
trait ClusterSuite extends UniTest with Eventually:

  /** A worker in this process, of the coordinator at `uri` */
  protected def localWorker(
      id: String,
      uri: String,
      token: ClusterToken,
      options: ClusterOptions,
      advertisedHost: String = "127.0.0.1",
      spoolDir: Option[File] = None,
      tls: Option[ClusterTls] = None
  ): HttpClusterWorker = HttpClusterWorker(
    id,
    WvletEngine(),
    uri,
    "127.0.0.1",
    0,
    advertisedHost,
    token,
    options,
    spoolDir,
    tls
  )

end ClusterSuite
