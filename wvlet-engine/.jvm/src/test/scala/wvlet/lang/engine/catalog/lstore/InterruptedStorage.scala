/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/** The storage of one process, which runs a body once between two of its calls */
private[lstore] class InterruptedStorage(inner: LogStorage) extends LogStorage:
  private val left = AtomicInteger(0)
  private val hook = AtomicReference[Option[() => Unit]](None)

  /** Runs `body` before the `at`th call from now */
  def arm(at: Int)(body: => Unit): Unit =
    hook.set(Some(() => body))
    left.set(at)

  /** Whether the body hasn't run yet */
  def isArmed: Boolean = hook.get.isDefined

  def disarm(): Unit = hook.set(None)

  private def step(): Unit =
    if hook.get.isDefined && left.decrementAndGet() == 0 then
      hook.getAndSet(None).foreach(_())

  override def read(path: String): Option[Array[Byte]] =
    step()
    inner.read(path)

  override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
    step()
    inner.putIfAbsent(path, bytes)

  override def list(prefix: String, after: Option[String], limit: Int): Seq[String] =
    step()
    inner.list(prefix, after, limit)

  override def put(path: String, bytes: Array[Byte]): Unit =
    step()
    inner.put(path, bytes)

  override def delete(path: String): Unit =
    step()
    inner.delete(path)

  override def info(path: String): Option[LogFileInfo] = inner.info(path)

  override def listInfo(prefix: String): Seq[(String, Option[LogFileInfo])] =
    step()
    inner.listInfo(prefix)

end InterruptedStorage
