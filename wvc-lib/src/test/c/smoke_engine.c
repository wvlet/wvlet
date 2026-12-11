// Checks a packaged libwvlet on a plain machine: smoke_engine <dir with nation.parquet>
#include <stdio.h>
#include <string.h>

#include "wvlet.h"

int main(int argc, char **argv) {
  if (argc < 2) {
    fprintf(stderr, "usage: smoke_engine <data dir>\n");
    return 2;
  }
  char config[1024];
  snprintf(config, sizeof(config), "{\"baseDir\":\"%s\"}", argv[1]);
  int64_t engine = wvlet_engine_open(config);
  if (engine <= 0) {
    fprintf(stderr, "wvlet_engine_open failed\n");
    return 1;
  }
  char *r = wvlet_engine_query_json(
      engine, "from 'nation.parquet' where n_regionkey = 1 | agg _.count as n");
  printf("%s\n", r ? r : "(null)");
  int ok = r != NULL && strstr(r, "\"success\":true") != NULL && strstr(r, "[[5]]") != NULL;
  wvlet_free_string(r);
  if (wvlet_engine_close(engine) != 0) ok = 0;
  printf(ok ? "libwvlet smoke test passed\n" : "libwvlet smoke test FAILED\n");
  return ok ? 0 : 1;
}
