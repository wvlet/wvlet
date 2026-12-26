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
package wvlet.lang.engine.catalog.lstore

import scala.scalajs.js

private[catalog] trait RealPathCompatImpl extends RealPathCompat:
  // A browser has no files with links
  override def realPath(path: String): Option[String] =
    if js.typeOf(js.Dynamic.global.process) == "undefined" then
      Some(path)
    else
      try
        val fs = js.Dynamic.global.process.getBuiltinModule("fs")
        Some(fs.realpathSync(path).asInstanceOf[String])
      catch
        case _: js.JavaScriptException =>
          None
