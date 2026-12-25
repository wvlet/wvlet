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
package wvlet.lang.embedded;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import wvlet.lang.engine.udf.UserFunction;

/** The Java usage of user-defined functions shown in website/docs/bindings/jvm.md */
public class WvletEmbedJavaUdfUsage {
  public static long plusOne() {
    try (WvletEmbed engine = WvletEmbed.open()) {
      engine.registerFunction(
          UserFunction.define("plus_one")
              .param("x", "long")
              .deterministic()
              .scalar("long", (Long x) -> x == null ? null : x + 1));
      engine.registerFunction(
          UserFunction.define("tokens")
              .params("text: string")
              .table(
                  "token: string, pos: int",
                  (String text) -> {
                    List<Object[]> rows = new ArrayList<>();
                    String[] tokens = text.split(" ");
                    for (int i = 0; i < tokens.length; i++) {
                      rows.add(new Object[] {tokens[i], i});
                    }
                    return rows;
                  }));
      WvletEmbedResult result =
          engine.query(
              "from [[1, 'a b']] as t(id, text) apply tokens(text) select plus_one(id), token");
      if (result.rowCount() != 2) {
        throw new IllegalStateException("expected 2 rows: " + result.rowCount());
      }
      return (Long) result.get(0, 0);
    }
  }

  /** Dates cross as java.time.LocalDate, and two arguments as a two-argument lambda */
  public static String nextDay() {
    try (WvletEmbed engine = WvletEmbed.open()) {
      engine.registerFunction(
          UserFunction.define("add_days")
              .params("d: date, n: int")
              .scalar("date", (LocalDate d, Integer n) -> d.plusDays(n)));
      WvletEmbedResult result = engine.query("select add_days('2026-12-31'::date, 1) as d");
      return String.valueOf(result.get(0, 0));
    }
  }
}
