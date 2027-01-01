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
import wvlet.uni.test.UniTest

import java.io.File
import java.util.concurrent.TimeUnit

/** What the tests of clusters share */
trait ClusterSuite extends UniTest:

  /** Waits until `cond` holds, and fails if it doesn't within a minute */
  protected def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(1)
    var holds    = cond
    while !holds && System.nanoTime() < deadline do
      Thread.sleep(5)
      holds = cond
    if !holds then
      fail(s"Timed out waiting for ${what}")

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
