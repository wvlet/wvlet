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

private[runner] trait RunLeaseCompatImpl extends RunLeaseCompat:
  override def keep(file: String, owner: String, leaseMillis: Long)(refresh: => Unit): RunLease =
    new RunLease:
      private val heartbeat = Heartbeat.start((leaseMillis / 3).max(1L))(writing(refresh))
      override def writing[A](body: => A): A = synchronized(body)
      override def close(): Unit             = heartbeat.close()
