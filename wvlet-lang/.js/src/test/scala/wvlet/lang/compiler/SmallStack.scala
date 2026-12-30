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

/** Runs code on the stack of Node.js, which is about as small as that of a server's thread */
object SmallStack:
  /** What `body` fails with, or null */
  def errorOf(text: String)(body: => Unit): Throwable =
    try
      body
      null
    catch
      case e: Throwable =>
        e

end SmallStack
