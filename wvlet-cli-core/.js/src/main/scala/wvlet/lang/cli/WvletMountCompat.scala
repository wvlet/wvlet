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

import wvlet.lang.engine.catalog.lstore.WorkingCopy
import wvlet.lang.engine.catalog.lstore.WorkspaceMount

/** A mount's loop blocks, which Node's single thread can't: the npm CLI refuses `mount` */
object WvletMountCompat:
  val supported: Boolean = false

  def run(m: WorkspaceMount, report: WorkingCopy.Checkpoint => Unit): Unit = m.stop()
