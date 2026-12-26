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

/** Keeps the lease of a flow run's record valid while the caller's thread is busy with a stage */
private[runner] trait RunLease extends AutoCloseable:
  /** Write the record of the run. The lease isn't renewed meanwhile */
  def writing[A](body: => A): A

private[runner] trait RunLeaseCompat:
  /**
    * Renew the lease of the run recorded in `file`, while `owner` has the run, until the result is
    * closed. `refresh` renews it once
    */
  def keep(file: String, owner: String, leaseMillis: Long)(refresh: => Unit): RunLease

private[runner] object RunLease extends RunLeaseCompatImpl
