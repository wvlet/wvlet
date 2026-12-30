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

import java.util.ArrayList;
import java.util.List;

/** The Java usage shown in website/docs/bindings/jvm.md, compiled and run by WvletEmbedTest */
public class WvletEmbedJavaUsage {
  public static long countRegions(String dataDir) {
    try (WvletEmbed engine = WvletEmbed.open(dataDir)) {
      engine.query("model region = { from 'region.parquet' }");
      WvletEmbedResult result = engine.query("from region agg _.count as n");
      for (int i = 0; i < result.columnCount(); i++) {
        System.out.println(result.columnName(i) + ": " + result.columnType(i));
      }
      return (Long) result.get(0, 0);
    }
  }

  public static List<String> itemsAbove(String database, double minPrice) {
    List<String> found = new ArrayList<>();
    try (WvletEmbed engine = WvletEmbed.open(WvletEmbedConfig.defaults().withDatabase(database))) {
      engine.query("from [[1, 'apple', 1.5], [2, 'pear', 2.25]] as t(id, name, price) save to items");
      WvletEmbedResult result = engine.query("from items where price > ?", List.of(minPrice));
      for (WvletEmbedRow row : result.rowList()) {
        found.add(row.getLong("id") + " " + row.getString("name") + " " + row.getBigDecimal("price"));
      }
    }
    return found;
  }

  public static List<String> withOptions() {
    List<String> found = new ArrayList<>();
    WvletQueryOptions options =
        WvletQueryOptions.defaults()
            .withParams(List.of(java.time.LocalDate.of(2026, 1, 31)))
            .withLanguage(QueryLanguage.Sql)
            .withMaxRows(1);
    try (WvletEmbed engine = WvletEmbed.open();
        WvletEmbedCursor cursor = engine.openQuery("SELECT ? AS d UNION ALL SELECT NULL", options)) {
      while (cursor.hasNext()) {
        WvletEmbedRow row = cursor.next();
        found.add(row.isNull("d") ? "null" : row.getDate("d").toString());
      }
    }
    return found;
  }
}
