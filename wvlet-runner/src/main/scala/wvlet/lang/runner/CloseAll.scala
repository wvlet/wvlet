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
package wvlet.lang.runner

/** Closes resources that must not keep each other open */
private[lang] object CloseAll:
  /** Closes every resource in order, then throws the first failure, if any */
  def apply(resources: AutoCloseable*): Unit =
    var failure: Option[Throwable] = None
    resources.foreach { r =>
      try
        r.close()
      catch
        case e: Throwable =>
          failure match
            case Some(first) =>
              if first ne e then
                first.addSuppressed(e)
            case None =>
              failure = Some(e)
    }
    failure.foreach(e => throw e)
