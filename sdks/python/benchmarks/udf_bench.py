#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Times user-defined functions over each transport of the Python SDK.

    WVLET_LIBRARY_PATH=.../libwvlet.dylib python benchmarks/udf_bench.py [rows]

For a long function (x * 2) and a string function (upper case), it runs the
same aggregation over a Parquet file of `rows` rows (default 1,000,000) with:

- builtin: the engine's own expression, no user code
- row: a Python function per row, JSON batches
- arrow-json: kind="arrow" over JSON batches (libraries before the Arrow C Data Interface)
- arrow-c: kind="arrow" over the Arrow C Data Interface

and prints the median wall time of the runs in milliseconds.
"""

import os
import statistics
import sys
import tempfile
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import wvlet
from wvlet import connect

RUNS = 5


def timed(conn, query):
    times = []
    result = None
    for _ in range(RUNS):
        start = time.perf_counter()
        result = conn.query(query).rows
        times.append((time.perf_counter() - start) * 1000)
    return statistics.median(times), result


def main():
    rows = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
    with tempfile.TemporaryDirectory() as data:
        pq.write_table(pa.table({
            "x": pa.array(range(rows), type=pa.int64()),
            "s": pa.array([f"value {i % 1000}" for i in range(rows)]),
        }), os.path.join(data, "bench.parquet"))
        cases = {
            "long": ("long", "x", lambda x: x * 2, lambda x: pc.multiply(x, 2), "(x * 2)",
                     "sum"),
            "string": ("string", "s", lambda s: s.upper(), pc.utf8_upper, "s.upper", "max"),
        }
        print(f"{rows:,} rows, median of {RUNS} runs (ms)")
        print(f"{'function':<8} {'builtin':>9} {'row':>9} {'arrow-json':>11} {'arrow-c':>9}")
        for name, (t, col, row_fn, arrow_fn, builtin, agg) in cases.items():
            with connect(base_dir=data) as conn:
                conn.create_function("f_row", row_fn, args=[t], returns=t)
                wvlet.functions.use_arrow_c_data = False
                conn.create_function("f_arrow_json", arrow_fn, args=[t], returns=t, kind="arrow")
                wvlet.functions.use_arrow_c_data = True
                conn.create_function("f_arrow_c", arrow_fn, args=[t], returns=t, kind="arrow")
                base = f"from 'bench.parquet' | agg "
                ms = {}
                expected = None
                for mode, expr in [("builtin", builtin), ("row", f"f_row({col})"),
                                   ("arrow-json", f"f_arrow_json({col})"),
                                   ("arrow-c", f"f_arrow_c({col})")]:
                    ms[mode], result = timed(conn, f"{base}{expr}.{agg} as v")
                    if expected is None:
                        expected = result
                    elif result != expected:
                        raise AssertionError(f"{mode} gave {result}, not {expected}")
                print(f"{name:<8} {ms['builtin']:>9.0f} {ms['row']:>9.0f} "
                      f"{ms['arrow-json']:>11.0f} {ms['arrow-c']:>9.0f}")


if __name__ == "__main__":
    main()
