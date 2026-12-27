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

import wvlet.lang.server.QueryManagerConfig
import wvlet.uni.log.LogSupport

/**
  * A stored change of a queue's settings.
  *
  * @param base
  *   the configured settings when the change was made. Once they differ, the queues file (or the
  *   server's options) was edited since, and the edit wins
  */
case class StoredLimits(base: QueueLimits, changes: QueueOverride)

/** Changes queue settings at run time, and keeps the changes in the job store */
class QueueLimitStore(store: JobStore, admission: JobAdmission) extends LogSupport:

  /** Applies the stored changes, without those of queues whose configuration changed since */
  def load(): Unit = synchronized {
    store
      .queueLimits
      .foreach { (path, stored) =>
        if !isKnown(path) || baseOf(path) != stored.base then
          info(s"Dropped the changed limits of queue '${path}': its configuration changed")
          store.setQueueLimits(path, None)
      }
    apply()
  }

  // The default limit of the server follows the machine's CPUs, so a change of it is no edit
  private def baseOf(path: QueuePath): QueueLimits =
    val limits = admission.configuredLimitsOf(path)
    if path.isRoot && limits.maxRunning.contains(QueryManagerConfig.defaultMaxRunningQueries) then
      limits.noMaxRunning()
    else
      limits

  /** Whether `path` is the whole server, a configured queue, or one created on demand */
  def isKnown(path: QueuePath): Boolean =
    path.isRoot || admission.config.definitionOf(path).isDefined

  /** Adds `changes` to those of the queue, or replaces them with `reset` */
  def set(path: QueuePath, changes: QueueOverride, reset: Boolean): Unit = synchronized {
    val before =
      if reset then
        QueueOverride()
      else
        store.queueLimits.get(path).map(_.changes).getOrElse(QueueOverride())
    val next = before.updated(changes)
    store.setQueueLimits(path, Option.unless(next.isEmpty)(StoredLimits(baseOf(path), next)))
    apply()
  }

  private def apply(): Unit = admission.setOverrides(
    store.queueLimits.map((path, s) => path -> s.changes)
  )

end QueueLimitStore
