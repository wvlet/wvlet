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

import wvlet.lang.engine.exec.TaskRunner

import java.io.File
import java.lang.management.ManagementFactory
import java.util.concurrent.ConcurrentHashMap

import scala.jdk.CollectionConverters.*

/**
  * Starts workers as processes on this host, which end with this process. They share the machine:
  * each has its part of the CPUs, and of half the memory unless `heapBytes` says how much.
  *
  * @param config
  *   how a worker joins, without its id
  * @param dir
  *   the folder of the workers' logs and spools
  * @param maxWorkers
  *   the most workers that run at once
  */
final class LocalWorkerStarter(
    config: ClusterWorkerConfig,
    token: ClusterToken,
    dir: File,
    maxWorkers: Int,
    heapBytes: Option[Long] = None
) extends WorkerStarter:
  val threads: Int = (TaskRunner.default.parallelism / maxWorkers).max(1)
  val slots: Int   = config.slots.getOrElse(ClusterOptions.sizedSlots(threads))

  private val heap: Long = heapBytes.getOrElse(
    (LocalWorkerStarter.machineBytes / 2 / maxWorkers).max(LocalWorkerStarter.MinHeapBytes)
  )

  private val launcher = WorkerLauncher.LocalProcess(jvmOptions =
    LocalWorkerStarter.inheritedOptions ++
      Seq(s"-Xmx${heap >> 20}m", s"-Dwvlet.engine.parallelism=${threads}")
  )

  private val running = ConcurrentHashMap.newKeySet[File]()

  def start(id: String): StartedWorker =
    LocalWorkerStarter.dropOldLogs(dir, !running.contains(_))
    val spool = File(dir, s"${id}.spool")
    val w     = launcher.launch(
      config.withId(id).withSlots(slots).withSpoolDir(spool.getAbsolutePath),
      token.current,
      File(dir, s"${id}.log")
    )
    running.add(w.log)
    w.process
      .onExit()
      .thenRun { () =>
        running.remove(w.log)
        LocalWorkerStarter.delete(spool)
      }
    new StartedWorker:
      def isAlive: Boolean = w.isAlive
      def stop(): Unit     = w.stop()
      def describe: String =
        val state =
          if w.isAlive then
            "it still runs"
          else
            s"exit code ${w.process.exitValue()}"
        s"${state}, see ${w.log}"

end LocalWorkerStarter

object LocalWorkerStarter:
  private final val MinHeapBytes = 256L << 20

  /** The logs of ended workers that are kept */
  private final val LogsKept = 20

  // What the launch script of the CLI sets for this JVM version
  private def inheritedOptions: Seq[String] =
    val kept = Seq(
      "--enable-native-access",
      "--sun-misc-unsafe-memory-access",
      "--add-modules",
      "--add-opens",
      "--add-exports"
    )
    ManagementFactory
      .getRuntimeMXBean
      .getInputArguments
      .asScala
      .toSeq
      .filter(a => kept.exists(k => a.startsWith(s"${k}=")))

  private def machineBytes: Long =
    ManagementFactory.getOperatingSystemMXBean match
      case os: com.sun.management.OperatingSystemMXBean =>
        os.getTotalMemorySize
      case _ =>
        Runtime.getRuntime.maxMemory()

  private def filesOf(dir: File): Seq[File] = Option(dir.listFiles()).fold(Seq.empty[File])(_.toSeq)

  private def dropOldLogs(dir: File, isEnded: File => Boolean): Unit = filesOf(dir)
    .filter(f => f.getName.endsWith(".log") && isEnded(f))
    .sortBy(-_.lastModified())
    .drop(LogsKept)
    .foreach(_.delete())

  private[distributed] def delete(f: File): Unit =
    filesOf(f).foreach(delete)
    f.delete()

end LocalWorkerStarter
