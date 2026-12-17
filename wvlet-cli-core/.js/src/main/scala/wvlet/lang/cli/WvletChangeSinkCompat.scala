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

/** Change sinks on Node.js: none, since the CLI can't wait for an HTTP answer on the event loop */
private[cli] object WvletChangeSinkCompat:
  def canBlock: Boolean = false

  def providers: Seq[WvletChangeSinkProvider] = Nil
