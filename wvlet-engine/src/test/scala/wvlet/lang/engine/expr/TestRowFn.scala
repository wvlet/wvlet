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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.PType

/**
  * Row functions of hand-written closures for tests in other packages. Their function equals only
  * itself in an [[ExprId]], as no registry makes it
  */
object TestRowFn:
  def apply(
      name: String,
      args: Seq[VExpr],
      ptype: PType,
      f: Array[Any] => Any,
      nullSafe: Boolean = false
  ): RowFn = RowFn(name, args, ptype, f, nullSafe, FnRef.Opaque("test"))
