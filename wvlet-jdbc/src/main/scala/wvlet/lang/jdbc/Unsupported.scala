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
package wvlet.lang.jdbc

import java.sql.SQLException
import java.sql.SQLFeatureNotSupportedException
import java.sql.Wrapper

/**
  * Shared parts of the driver's JDBC classes: `unwrap` for java.sql.Wrapper, and the exception for
  * the JDBC features the driver leaves out
  */
private[jdbc] trait Unsupported extends Wrapper:
  protected def unsupported(feature: String): Nothing =
    throw SQLFeatureNotSupportedException(s"${feature} is not supported by the Wvlet JDBC driver")

  override def unwrap[T](iface: Class[T]): T =
    if iface.isInstance(this) then
      iface.cast(this)
    else
      throw SQLException(s"Not a wrapper of ${iface.getName}")

  override def isWrapperFor(iface: Class[?]): Boolean = iface.isInstance(this)
