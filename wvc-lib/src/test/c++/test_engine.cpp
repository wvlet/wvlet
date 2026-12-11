// Runs a query through libwvlet's engine API. Run from wvc-lib/ (make c++-engine).
#include <cstdio>
#include <memory>
#include <string>

#include "wvlet.h"

// Owns a string returned by libwvlet
static std::string take(char *s) {
  std::unique_ptr<char, decltype(&wvlet_free_string)> owned(s, wvlet_free_string);
  return owned ? std::string(owned.get()) : std::string();
}

int main() {
  int64_t engine = wvlet_engine_open(R"({"baseDir":"../spec/tpch/data"})");
  if (engine <= 0) {
    std::puts("FAILED: open an engine");
    return 1;
  }
  take(wvlet_engine_register_table(engine, "region", "region.parquet"));
  std::string json = take(wvlet_engine_query_json(
      engine, "from region order by r_regionkey select r_name limit 2"));
  wvlet_engine_close(engine);
  std::printf("%s\n", json.c_str());
  if (json.find(R"("success":true)") == std::string::npos ||
      json.find(R"([["AFRICA"],["AMERICA"]])") == std::string::npos) {
    std::puts("FAILED: query a registered table");
    return 1;
  }
  std::puts("C++ engine check passed");
  return 0;
}
