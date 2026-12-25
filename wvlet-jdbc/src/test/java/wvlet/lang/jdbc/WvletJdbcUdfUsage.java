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

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import wvlet.lang.engine.udf.UserFunction;

/** The JDBC usage of user-defined functions shown in website/docs/bindings/jdbc.md */
public class WvletJdbcUdfUsage {
  public static String shout() throws SQLException {
    try (Connection conn = DriverManager.getConnection("jdbc:wvlet:")) {
      conn.unwrap(WvletConnection.class)
          .registerFunction(
              UserFunction.define("shout")
                  .param("s", "string")
                  .scalar("string", (String s) -> s == null ? null : s.toUpperCase() + "!"));
      try (Statement stmt = conn.createStatement();
          ResultSet rs = stmt.executeQuery("select shout('hello') as s")) {
        rs.next();
        return rs.getString(1);
      }
    }
  }
}
