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
package wvlet.lang.cli

import wvlet.lang.engine.distributed.ClusterWorkerConfig
import wvlet.lang.engine.distributed.ClusterWorkerMain
import wvlet.lang.server.WvletServer
import wvlet.lang.server.WvletServerOptions
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

case class WvletClusterWorkerOption(
    @option(prefix = "--coordinator", description = "The coordinator's URL (http://host:port)")
    coordinator: Option[String] = None,
    @option(prefix = "--id", description = "Worker id (default: <host>-<pid>)")
    id: Option[String] = None,
    @option(prefix = "--host", description = "Address to listen on (default: 0.0.0.0)")
    host: Option[String] = None,
    @option(prefix = "--port", description = "Port to serve pages on (default: any free port)")
    port: Option[String] = None,
    @option(prefix = "--advertise", description = "Host name other processes reach this worker by")
    advertise: Option[String] = None,
    @option(
      prefix = "--slots",
      description = "Task threads (default: a slot per 2 engine threads, at least 2)"
    )
    slots: Option[String] = None,
    @option(prefix = "--spool-dir", description = "Folder for pages spilled to disk")
    spoolDir: Option[String] = None,
    @option(prefix = "--heartbeat-millis", description = "Heartbeat interval")
    heartbeatMillis: Option[String] = None,
    @option(
      prefix = "--drain-seconds",
      description = "How long a stopping worker may take to finish its tasks (default: 300)"
    )
    drainSeconds: Option[Int] = None,
    @option(
      prefix = "--max-silence-seconds",
      description = "Exit once the coordinator hasn't answered for this long (default: keep trying)"
    )
    maxSilenceSeconds: Option[Int] = None,
    @option(
      prefix = "--token-from-stdin",
      description = "Read the cluster token from stdin, and exit when stdin closes"
    )
    tokenFromStdin: Boolean = false
)

/**
  * `wvlet server start` of the JVM CLI, which also starts servers and the workers of their clusters
  */
class WvletServerCommand(opts: WvletCliGlobalOption) extends WvletServerCommands:

  @command(description = "Start the server and its web UI")
  def start(options: WvletServerOptions): Unit =
    WvletServer.requireJdk()
    WvletServer.startServer(options)

  /**
    * The command that a coordinator's ssh launcher runs on each host. The cluster token comes from
    * `WVLET_CLUSTER_TOKEN` or the file `WVLET_CLUSTER_TOKEN_FILE` names, or from stdin with
    * `--token-from-stdin`
    */
  @command(description = "Join the cluster of a server as a worker process")
  def worker(o: WvletClusterWorkerOption): Unit =
    val args =
      Seq(
        "--coordinator"        -> o.coordinator,
        "--id"                 -> o.id,
        "--host"               -> o.host,
        "--port"               -> o.port,
        "--advertise"          -> o.advertise,
        "--slots"              -> o.slots,
        "--spool-dir"          -> o.spoolDir,
        "--heartbeat-millis"   -> o.heartbeatMillis,
        "--drain-millis"       -> o.drainSeconds.map(s => (s * 1000L).toString),
        "--max-silence-millis" -> o.maxSilenceSeconds.map(s => (s * 1000L).toString)
      ).flatMap((k, v) => v.toSeq.flatMap(Seq(k, _))) ++ (
        if o.tokenFromStdin then
          Seq(ClusterWorkerConfig.TokenFromStdin)
        else
          Nil
      )
    ClusterWorkerMain.main(args.toArray)

end WvletServerCommand
