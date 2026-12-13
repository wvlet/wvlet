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

import java.util.List;
import wvlet.lang.engine.udf.UserFunction;

/** The Java usage of user-defined functions shown in website/docs/bindings/jvm.md */
public class WvletEmbedJavaUdfUsage {
  public static long plusOne() {
    try (WvletEmbed engine = WvletEmbed.open()) {
      engine.registerFunction(
          UserFunction.scalarRows(
              "plus_one",
              new String[] {"x"},
              new String[] {"long"},
              "long",
              true,
              args -> args[0] == null ? null : (Long) args[0] + 1));
      engine.registerFunction(
          UserFunction.tableRows(
              "repeat_text",
              new String[] {"s", "n"},
              new String[] {"string", "long"},
              new String[] {"copy"},
              new String[] {"string"},
              false,
              args -> List.of(new Object[] {args[0]}, new Object[] {args[0]})));
      WvletEmbedResult result =
          engine.query(
              "from [[2, 'a']] as t(x, s) apply repeat_text(s, x) select plus_one(x) as y");
      if (result.rowCount() != 2) {
        throw new IllegalStateException("expected 2 rows: " + result.rowCount());
      }
      return (Long) result.get(0, 0);
    }
  }
}
