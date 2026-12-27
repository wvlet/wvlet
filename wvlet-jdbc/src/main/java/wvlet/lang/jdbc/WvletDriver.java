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
package wvlet.lang.jdbc;

import java.sql.DriverManager;
import java.sql.SQLException;

/**
 * The JDBC driver of the embedded Wvlet engine, for URLs {@code jdbc:wvlet:<folder>}. It registers
 * itself with {@link DriverManager} when the class loads, as JDBC requires; the driver itself is
 * {@link WvletDriverImpl}.
 */
public final class WvletDriver extends WvletDriverImpl {
  static {
    try {
      DriverManager.registerDriver(new WvletDriver());
    } catch (SQLException e) {
      throw new ExceptionInInitializerError(e);
    }
  }
}
