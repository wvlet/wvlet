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
package wvlet.lang.compiler

import java.lang.ref.WeakReference

/**
  * How the name table holds an interned name: weakly, so names nobody references can be collected
  */
private[compiler] object NameRefCompat:
  def hold(t: TermName): AnyRef = WeakReference(t)

  /** The held name, or null when it was collected */
  def get(r: AnyRef): TermName = r.asInstanceOf[WeakReference[TermName]].get()
