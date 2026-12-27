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
package wvlet.lang.runner.compat

import wvlet.uni.log.LogSupport

import scala.scalajs.js
import scala.util.control.NonFatal

/**
  * A stage blocks Node's event loop, so a worker thread renews the lease in the record's file. The
  * worker and the caller take turns by a lock in shared memory, so neither overwrites the other's
  * change
  */
private[runner] trait RunLeaseCompatImpl extends RunLeaseCompat with LogSupport:
  override def keep(file: String, owner: String, leaseMillis: Long)(refresh: => Unit): RunLease =
    val atomics = js.Dynamic.global.Atomics
    val lock    =
      js.Dynamic
        .newInstance(js.Dynamic.global.Int32Array)(
          js.Dynamic.newInstance(js.Dynamic.global.SharedArrayBuffer)(4)
        )
    val worker =
      try
        val threads = js.Dynamic.global.process.getBuiltinModule("node:worker_threads")
        val data    = js
          .Dynamic
          .literal(
            lock = lock,
            file = file,
            owner = owner,
            lease = leaseMillis.toDouble,
            period = (leaseMillis / 3).max(1L).toDouble
          )
        val w =
          js.Dynamic
            .newInstance(threads.Worker)(
              WorkerScript,
              js.Dynamic.literal(eval = true, workerData = data)
            )
        w.unref()
        w.on("error", (e: js.Any) => logger.debug(s"Can't renew the lease of a flow run: ${e}"))
        Some(w)
      catch
        case NonFatal(e) =>
          warn(s"Can't renew the lease of a flow run during its stages: ${e.getMessage}")
          None

    new RunLease:
      override def writing[A](body: => A): A =
        while atomics.compareExchange(lock, 0, 0, 1).asInstanceOf[Int] != 0 do
          atomics.applyDynamic("wait")(lock, 0, 1, 1000)
        try body
        finally atomics.store(lock, 0, 0)

      // Holding the lock, so that the worker isn't stopped between its two writes
      override def close(): Unit = worker.foreach(w => writing(w.terminate()))

  end keep

  private val WorkerScript = """
const { workerData: d } = require('node:worker_threads');
const fs = require('node:fs');
const tmp = d.file + '.lease';
setInterval(() => {
  // The runner is writing the record, with a new lease
  if (Atomics.compareExchange(d.lock, 0, 0, 1) !== 0) return;
  try {
    const run = JSON.parse(fs.readFileSync(d.file, 'utf8'));
    if (run.owner === d.owner && run.state === 'running') {
      run.leaseExpiresAtMillis = Date.now() + d.lease;
      fs.writeFileSync(tmp, JSON.stringify(run));
      fs.renameSync(tmp, d.file);
    }
  } catch (e) {
    // The next renewal may succeed
  } finally {
    Atomics.store(d.lock, 0, 0);
    Atomics.notify(d.lock, 0);
  }
}, d.period);
"""

end RunLeaseCompatImpl
