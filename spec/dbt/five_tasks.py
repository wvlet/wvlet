#!/usr/bin/env -S uv run --script
# /// script
# requires-python = "==3.12.*"
# dependencies = ["dbt-core==1.12.8", "dbt-duckdb==1.12.0", "duckdb==2.0.1"]
# ///
"""Compare five modeling tasks in Wvlet and dbt, on the project of spec/dbt/shop. See design/dbt-comparison.md.

    uv run --script spec/dbt/five_tasks.py --wvlet <pack>/bin/wvlet --dbt-v2 --rounds 5

Each task is a list of edits and commands that an experienced user of the tool would make. The script
counts them, times the commands, and checks the rows at the end. It works in a temporary folder.
--dbt-v2 also installs dbt v2 there, from PyPI. That is a download under the dbt Product Licensing Agreement.
"""
import argparse, csv, difflib, os, platform, re, shutil, statistics, subprocess, sys, tempfile, time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from importlib.metadata import version
from pathlib import Path

import duckdb

DBT_V2 = "dbt==2.0.20"
SHOP = Path(__file__).resolve().parent / "shop"
RAW = {
    "customers": "id int, email varchar, first_name varchar, last_name varchar, country varchar, "
                 "created_at timestamp, updated_at timestamp",
    "orders": "id int, customer_id int, status varchar, ordered_at timestamp, updated_at timestamp",
    "payments": "id int, order_id int, method varchar, status varchar, amount_cents int, "
                "updated_at timestamp",
    "events": "id int, customer_id int, page varchar, event_time timestamp",
}
PROFILE = """\
shop:
  target: dev
  outputs:
    dev:
      type: duckdb
      path: shop.duckdb
      threads: 4
"""
# The least that dbt needs, for the task that writes it
SHORT_PROFILE = """\
shop:
  outputs:
    default:
      type: duckdb
      path: shop.duckdb
"""


@dataclass
class Write:
    """Write a new file"""
    path: str
    text: str


@dataclass
class Edit:
    """Replace a text that occurs once in a file"""
    path: str
    old: str
    new: str


@dataclass
class Run:
    """A command that the user types"""
    line: str
    fails: bool = False  # the task is about this failure
    shows: list = field(default_factory=list)  # what its output must contain


@dataclass
class Task:
    name: str
    dbt: list
    wvlet: list
    check: tuple = None  # the query of the final rows for dbt and for Wvlet, and the rows
    empty: bool = False  # start from an empty folder, not from the built shop project
    bad_rows: bool = False  # orders with a wrong status arrived since the last build


@dataclass
class Slip:
    """An easy mistake: what a user meets who makes it"""
    name: str
    task: Task  # its start and its check
    dbt: list
    wvlet: list


STATUSES = "('placed', 'shipped', 'completed', 'returned')"

START = Task(
    "1. Start: raw tables to a tested model",
    empty=True,
    dbt=[
        Write("dbt_project.yml", "name: shop\nprofile: shop\n"),
        Write("profiles.yml", SHORT_PROFILE),
        Write("models/schema.yml", """\
sources:
  - name: raw
    tables:
      - name: orders
models:
  - name: stg_orders
    columns:
      - name: order_id
        data_tests: [unique, not_null]
"""),
        Write("models/stg_orders.sql", """\
select id as order_id, customer_id, lower(status) as status, ordered_at
from {{ source('raw', 'orders') }}
"""),
        Run("dbt build"),
        Run("dbt show -s stg_orders", shows=["100", "completed"]),
    ],
    wvlet=[
        Write("stg_orders.wv", """\
type order_key = {
  order_id: int primary key
}
model stg_orders extends order_key with { materialized: 'table' } = {
  from raw.orders
  select id as order_id, customer_id, status.lower as status, ordered_at
}
"""),
        Run("wvlet build"),
        Run('wvlet run "from stg_orders limit 5"', shows=["100", "completed"]),
    ],
    check=("select count(*), count(distinct status) from stg_orders",
           "from built.stg_orders agg _.count, status.count_distinct", ["8,4"]),
)

ADD = Task(
    "2. Add a model on top",
    dbt=[
        Write("models/marts/revenue_by_month.sql", """\
select date_trunc('month', ordered_on) as month, count(*) as orders, sum(paid_amount) as revenue
from {{ ref('fct_orders') }}
group by 1
"""),
        # Before its tests, for dbt v1: see the slip below
        Run("dbt show -s revenue_by_month", shows=["120.5"]),
        Edit("models/marts/schema.yml", "  - name: revenue_by_country\n", """\
  - name: revenue_by_month
    columns:
      - name: month
        data_tests: [unique, not_null]
  - name: revenue_by_country
"""),
        Run("dbt build -s revenue_by_month"),
    ],
    wvlet=[
        Write("models/marts/revenue_by_month.wv", """\
type month_key = {
  month: date primary key
}
model revenue_by_month extends month_key with { materialized: 'table' } = {
  from fct_orders
  group by date_trunc('month', ordered_on)::date as month
  agg _.count as orders, paid_amount.sum as revenue
}
"""),
        Run('wvlet run "from revenue_by_month"', shows=["120.50"]),
        Run("wvlet build -s revenue_by_month"),
    ],
    check=("select month::date, orders, revenue from revenue_by_month order by 1",
           "from built.revenue_by_month select month, orders, revenue order by month",
           ["2026-01-01,1,120.50", "2026-02-01,7,105.25"]),
)

RENAME = Task(
    "3. Rename a column that others read",
    dbt=[
        Run("grep -rn paid_amount models", shows=["dim_customers"]),
        Edit("models/marts/fct_orders.sql", "0) as paid_amount", "0) as amount_paid"),
        Edit("models/marts/schema.yml", "- name: paid_amount", "- name: amount_paid"),
        Edit("models/marts/dim_customers.sql", "then paid_amount", "then amount_paid"),
        Edit("models/marts/revenue_by_country.sql", "o.paid_amount", "o.amount_paid"),
        Run("dbt build -s fct_orders+ -f"),
    ],
    wvlet=[
        Run("grep -rn paid_amount models", shows=["dim_customers"]),
        Edit("models/marts/fct_orders.wv", "  paid_amount: decimal", "  amount_paid: decimal"),
        Edit("models/marts/fct_orders.wv", "coalesce(paid_amount, 0) as paid_amount",
             "coalesce(paid_amount, 0) as amount_paid"),
        Edit("models/marts/dim_customers.wv", "then paid_amount", "then amount_paid"),
        Edit("models/marts/revenue_by_country.wv", "paid_amount.sum", "amount_paid.sum"),
        Run("wvlet build -s fct_orders+"),
    ],
    check=("select sum(amount_paid), (select sum(revenue) from dim_customers), "
           "(select sum(revenue) from revenue_by_country) from fct_orders",
           "from built.fct_orders agg amount_paid.sum as a "
           "cross join { from built.dim_customers agg revenue.sum as b } "
           "cross join { from built.revenue_by_country agg revenue.sum as c }", ["225.75,195.76,205.75"]),
)

BAD_ROW = Task(
    "4. Find the rows behind a failed test",
    bad_rows=True,
    dbt=[
        Run("dbt build", fails=True, shows=["accepted_values_stg_orders_status"]),
        Run(f"""dbt show --inline "select * from {{{{ ref('stg_orders') }}}} where status not in {STATUSES}\"""",
            shows=["110", "111"]),
    ],
    wvlet=[
        # The build prints the command that shows the rows
        Run("wvlet build", fails=True,
            shows=["tests/orders.wv", f"""wvlet run "from stg_orders where status not in {STATUSES}\""""]),
        Run(f"""wvlet run "from stg_orders where status not in {STATUSES}\"""", shows=["110", "111"]),
    ],
)

BACKFILL = Task(
    "5. Backfill an incremental model",
    dbt=[
        Edit("models/marts/fct_orders.sql", "when status = 'success' then",
             "when status = 'success' and method <> 'coupon' then"),
        Run("dbt build -s fct_orders+ -f"),
        Run("""dbt show --inline "select * from {{ ref('fct_orders') }} where order_id = 102\"""",
            shows=["70.25"]),
    ],
    wvlet=[
        Edit("models/marts/fct_orders.wv", "if status = 'success' then",
             "if status = 'success' and method != 'coupon' then"),
        Run("wvlet build -s order_payments+"),
        Run('wvlet run "from fct_orders where order_id = 102"', shows=["70.25"]),
    ],
    check=("select sum(paid_amount), (select sum(revenue) from dim_customers), "
           "(select sum(revenue) from revenue_by_country) from fct_orders",
           "from built.fct_orders agg paid_amount.sum as a "
           "cross join { from built.dim_customers agg revenue.sum as b } "
           "cross join { from built.revenue_by_country agg revenue.sum as c }", ["220.75,190.76,200.75"]),
)

TASKS = [START, ADD, RENAME, BAD_ROW, BACKFILL]

SLIPS = [
    Slip("Read the first model by its name", START,
         dbt=START.dbt[:-1] + [Run("dbt show -s stg_orders", shows=["completed"])],
         wvlet=START.wvlet[:-1] + [Run('wvlet run "from stg_orders limit 5"', shows=["completed"])]),
    Slip("Read all 8 rows of an incremental model by its name", RENAME,
         dbt=[Run("dbt show -s fct_orders --limit 10", shows=["102", "107"])],
         wvlet=[Run('wvlet run "from fct_orders limit 10"', shows=["102", "107"])]),
    # In dbt v1, dbt show runs the tests of the model too, which need its table
    Slip("Preview a new model whose tests are written", ADD,
         dbt=[ADD.dbt[0], ADD.dbt[2], ADD.dbt[1]], wvlet=ADD.wvlet[:2]),
    Slip("Misspell a column in the new model", ADD,
         dbt=[ADD.dbt[0], ADD.dbt[2],
              Edit("models/marts/revenue_by_month.sql", "paid_amount", "paid_amout"), Run("dbt build")],
         wvlet=[ADD.wvlet[0],
                Edit("models/marts/revenue_by_month.wv", "paid_amount", "paid_amout"), Run("wvlet build")]),
    Slip("Rename a column but miss one of its readers", RENAME,
         dbt=[s for s in RENAME.dbt if getattr(s, "path", "") != "models/marts/dim_customers.sql"],
         wvlet=[s for s in RENAME.wvlet if getattr(s, "path", "") != "models/marts/dim_customers.wv"]),
    Slip("Rename a column, then build with no flags", RENAME,
         dbt=RENAME.dbt[:-1] + [Run("dbt build")], wvlet=RENAME.wvlet[:-1] + [Run("wvlet build")]),
    Slip("Change the logic, then build with no flags", BACKFILL,
         dbt=[BACKFILL.dbt[0], Run("dbt build")], wvlet=[BACKFILL.wvlet[0], Run("wvlet build")]),
]


def isolated(work, bin_dir):
    """An environment without the user's settings, whose home, caches, and drivers are in the work folder"""
    home = str(work / "home")
    return {
        **{k: v for k, v in os.environ.items() if not k.startswith(("DBT_", "XDG_", "UV_", "WVLET_HOME"))},
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "HOME": home, "JAVA_OPTS": f"-Duser.home={home}",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DBT_ENGINE_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DO_NOT_TRACK": "1", "NO_COLOR": "1",
    }


def install_dbt_v2(work):
    """Install dbt v2 into the work folder, and return the folder of its launcher"""
    venv, env = work / "dbt-v2", isolated(work, "")
    for command in (["uv", "venv", "--no-config", "--python", sys.executable, venv],
                    ["uv", "pip", "install", "--no-config", "--python", venv / "bin" / "python", DBT_V2]):
        p = subprocess.run(command, env=env, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if p.returncode != 0:
            sys.exit(f"{DBT_V2} can't be installed:\n{p.stdout}")
    return venv / "bin"


class Tool:
    """The files, environment, and tables of one tool"""

    def __init__(self, name, bin_dir, work):
        self.name, self.work = name, work
        # Start from an empty folder, or from the built shop project
        self.base = {empty: Path(tempfile.mkdtemp(prefix=f"{self.command}-", dir=work))
                     for empty in (True, False)}
        self.env = isolated(work, bin_dir)

    def steps(self, task):
        return task.dbt if self.command == "dbt" else task.wvlet

    def sh(self, folder, line, env={}):
        start = time.perf_counter()
        p = subprocess.run(line, shell=True, cwd=folder, env={**self.env, **env}, text=True,
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        seconds = time.perf_counter() - start
        return p.returncode, re.sub(r"\x1b\[[0-9;]*m", "", p.stdout), seconds

    def prepare(self):
        for empty, folder in self.base.items():
            if not empty:
                shutil.copytree(SHOP / self.command, folder, dirs_exist_ok=True)
                self.configure(folder)
            self.load(folder)
        code, out, _ = self.sh(self.base[False], f"{self.command} build")
        if code != 0:
            sys.exit(f"{self.name}: the shop project didn't build:\n{out}")

    def configure(self, folder):
        pass


class Dbt(Tool):
    command = "dbt"

    def configure(self, folder):
        (folder / "profiles.yml").write_text(PROFILE)

    def load(self, folder):
        with duckdb.connect(str(folder / "shop.duckdb")) as con:
            con.execute("create schema raw")
            for table, columns in RAW.items():
                con.execute(f"create table raw.{table} ({columns})")
                con.execute(f"copy raw.{table} from '{SHOP}/days/1/{table}.csv' (header)")

    def add_bad_rows(self, folder):
        with duckdb.connect(str(folder / "shop.duckdb")) as con:
            con.execute("insert into raw.orders values "
                        "(110, 1, 'lost', '2026-02-01 12:00:00', '2026-02-01 12:00:00'), "
                        "(111, 2, 'Lost', '2026-02-01 12:00:00', '2026-02-01 12:00:00')")

    def rows(self, folder, query):
        """The rows of the built tables as CSV lines, after a line of the column names"""
        with duckdb.connect(str(folder / "shop.duckdb"), read_only=True) as con:
            result = con.sql(query)
            return [",".join("" if v is None else str(v) for v in r)
                    for r in [result.columns, *result.fetchall()]]


class StrictDbt(Dbt):
    """dbt v2 with the project setting that checks columns"""

    def configure(self, folder):
        super().configure(folder)
        project = folder / "dbt_project.yml"
        old = "models:\n  shop:\n"
        text = project.read_text()
        if old not in text:
            sys.exit(f"{project} has no '{old}'")
        project.write_text(text.replace(old, old + "    +static_analysis: strict\n"))

    def steps(self, task):
        return [Write(s.path, s.text + "models:\n  +static_analysis: strict\n")
                if isinstance(s, Write) and s.path == "dbt_project.yml" else s for s in super().steps(task)]


class Wvlet(Tool):
    command = "wvlet"

    def __init__(self, name, bin_dir, work):
        super().__init__(name, bin_dir, work)
        # The timed commands run as a user starts them: JAVA_OPTS would keep them from the native
        # binary. They run in a project and name no profile, so they keep nothing in the home folder
        self.home_options = {"JAVA_OPTS": self.env.pop("JAVA_OPTS")}

    def script(self, folder, statements):
        """Run statements from a folder without models, and return the output"""
        path = Path(tempfile.mkstemp(suffix=".wv", dir=self.work)[1])
        path.write_text("\n;\n".join(statements))
        return self.sh(self.work / "home", f"wvlet run --format csv -f '{path}'", self.home_options)[:2]

    def load(self, folder):
        statements = [f"create database '{folder}/target/lstore/raw' as raw"]
        for table, columns in RAW.items():
            casts = ", ".join("{0}::{1} as {0}".format(*c.replace("varchar", "string").split())
                              for c in columns.split(", "))
            statements.append(f"from '{SHOP}/days/1/{table}.csv'\nselect {casts}\nsave to raw.{table}")
        code, out = self.script(folder, statements)
        if code != 0:
            sys.exit(out)

    def add_bad_rows(self, folder):
        at = "'2026-02-01 12:00:00'::timestamp"
        code, out = self.script(folder, [
            f"import '{folder}/target/lstore/raw' as raw",
            f"from [[110, 1, 'lost', {at}, {at}], [111, 2, 'Lost', {at}, {at}]] "
            "as t(id, customer_id, status, ordered_at, updated_at)\nappend to raw.orders"])
        if code != 0:
            sys.exit(out)

    def rows(self, folder, query):
        code, out = self.script(folder, [f"import '{folder}/target/lstore/main' as built", query])
        if code != 0:
            raise RuntimeError(f"{query}\n{out}")
        return out.strip().splitlines()


def changed_lines(old, new):
    """The lines that were written, edited, or deleted. Blank lines don't count"""
    a, b = ([l for l in t.splitlines() if l.strip()] for t in (old, new))
    return sum(max(i2 - i1, j2 - j1)
               for op, i1, i2, j1, j2 in difflib.SequenceMatcher(None, a, b, False).get_opcodes()
               if op != "equal")


def play(tool, task, steps):
    """Do the steps in a fresh copy. Returns the folder, the numbers, and the output of each command"""
    folder = Path(tempfile.mkdtemp(prefix=f"{tool.command}-", dir=tool.work)) / "shop"
    shutil.copytree(tool.base[task.empty], folder)
    if task.bad_rows:
        tool.add_bad_rows(folder)
    before, commands, seconds = {}, [], 0.0
    for step in steps:
        if isinstance(step, Run):
            code, out, took = tool.sh(folder, step.line)
            commands.append((step, code, out))
            seconds += took
            continue
        path = folder / step.path
        old = path.read_text() if path.exists() else ""
        before.setdefault(path, old)
        if isinstance(step, Write):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(step.text)
        else:
            if old.count(step.old) != 1:
                sys.exit(f"{step.path}: '{step.old}' occurs {old.count(step.old)} times")
            path.write_text(old.replace(step.old, step.new))
    lines = sum(changed_lines(old, path.read_text()) for path, old in before.items())
    return folder, lines, commands, seconds


def as_expected(step, code, out):
    return (code != 0) == step.fails and all(text in out for text in step.shows)


def numbers(rows):
    """Rows without the notation of decimals, times, and column types"""
    return [[str(float(v)) if re.fullmatch(r"-?[0-9.]+", v) else v for v in r]
            for r in csv.reader(rows)]


def final_rows(tool, folder, task):
    return numbers(tool.rows(folder, task.check[0 if tool.command == "dbt" else 1])[1:])


def slip_result(tool, slip):
    folder, _, commands, _ = play(tool, slip.task, tool.steps(slip))
    step, code, out = commands[-1]
    query = "select * from {} order by all" if tool.command == "dbt" else "from {}"
    published = [f"{'' if tool.command == 'dbt' else 'built.'}{t}" for t in
                 ("fct_orders", "dim_customers", "revenue_by_country")]
    if step.shows:
        result = ("works" if as_expected(step, code, out) else
                  "fails" if code != 0 else "succeeds, but shows other rows")
    elif code == 0:
        right = final_rows(tool, folder, slip.task) == numbers(slip.task.check[2])
        result = "works" if right else "succeeds with wrong rows in the tables"
    else:
        old = [tool.rows(tool.base[False], query.format(t)) for t in published]
        new = [tool.rows(folder, query.format(t)) for t in published]
        n = sum(sorted(a) != sorted(b) for a, b in zip(old, new))
        result = f"fails after changing {n} of {len(old)} tables" if n else "fails, changes no table"
        if any(len(b) < len(a) for a, b in zip(old, new)):
            result += ", and rows are lost"
    errors = [l.strip() for l in out.splitlines() if re.search(r"error|not found", l, re.I)]
    return result, errors


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--wvlet", required=True, help="the wvlet launcher to measure")
    p.add_argument("--dbt-v2", action="store_true", help=f"compare with {DBT_V2} too")
    p.add_argument("--rounds", type=int, default=1, help="times are medians of this many rounds")
    p.add_argument("--verbose", action="store_true", help="print the output of every command")
    args = p.parse_args()
    launcher = Path(args.wvlet).absolute()
    if launcher.name != "wvlet" or not os.access(launcher, os.X_OK):
        p.error(f"{launcher} is not a wvlet launcher")

    work = Path(tempfile.mkdtemp(prefix="five-tasks-")).resolve()
    try:
        (work / "home").mkdir()
        tools = [Dbt("dbt v1", Path(sys.executable).parent, work), Wvlet("wvlet", launcher.parent, work)]
        only_slips = []
        if args.dbt_v2:
            v2 = install_dbt_v2(work)
            tools.insert(1, Dbt("dbt v2", v2, work))
            only_slips = [StrictDbt("dbt v2, strict", v2, work)]
        with ThreadPoolExecutor() as pool:
            list(pool.map(Tool.prepare, tools + only_slips))
        measure(tools, only_slips, args, launcher)
    finally:
        shutil.rmtree(work, ignore_errors=True)


def measure(tools, only_slips, args, launcher):
    wvlet = tools[-1].sh(tools[-1].work, "wvlet --version")[1].strip()
    aot = (launcher.parent.parent / "runtime" / "wvlet.aot").exists()
    native = (launcher.parent.parent / "runtime" / "bin" / "wvlet-native").exists()
    print(f"{wvlet} ({'with' if aot else 'WITHOUT'} the AOT cache, "
          f"{'with' if native else 'WITHOUT'} the native binary of a release), "
          f"dbt-core {version('dbt-core')}, dbt-duckdb {version('dbt-duckdb')}"
          f"{', ' + DBT_V2 if args.dbt_v2 else ''}\n{platform.system()} {platform.machine()}, "
          f"{os.cpu_count()} cores, load {os.getloadavg()[0]:.1f}, rounds: {args.rounds}\n")

    results = {}  # (task, tool) -> commands, characters, lines, correct, times
    failed = False
    for n in range(args.rounds):
        for task in TASKS:
            # Take turns, so that a change of the load hits every tool
            for tool in tools if n % 2 == 0 else reversed(tools):
                folder, lines, commands, seconds = play(tool, task, tool.steps(task))
                bad = [(s.line, out) for s, code, out in commands if not as_expected(s, code, out)]
                rows = final_rows(tool, folder, task) if task.check else []
                correct = not bad and (not task.check or rows == numbers(task.check[2]))
                if args.verbose and n == 0:
                    for s, code, out in commands:
                        print(f"--- {task.name} [{tool.name}]\n$ {s.line}\n{out}")
                if not correct:
                    failed = True
                    print(f"{task.name} [{tool.name}] is wrong: rows {rows}")
                    for line, out in bad:
                        print(f"$ {line}\n{out}")
                r = results.setdefault((task.name, tool.name), [
                    len(commands), sum(len(s.line) for s, _, _ in commands), lines, True, []])
                r[3] = r[3] and correct
                r[4].append(seconds)

    print("| Task | Tool | Commands | Characters typed in commands | Lines | Seconds (min-max) | Correct |")
    print("|---|---|--:|--:|--:|--:|---|")
    for tool in tools:
        r = [results[(t.name, tool.name)] for t in TASKS]
        results[("Total", tool.name)] = [sum(x[i] for x in r) for i in range(3)] + [
            all(x[3] for x in r), [sum(x[4][n] for x in r) for n in range(args.rounds)]]
    for name in [t.name for t in TASKS] + ["Total"]:
        for tool in tools:
            commands, chars, lines, correct, times = results[(name, tool.name)]
            print(f"| {name} | {tool.name} | {commands} | {chars} | {lines} | "
                  f"{statistics.median(times):.1f} ({min(times):.1f}-{max(times):.1f}) | "
                  f"{'yes' if correct else 'NO'} |")

    tools = tools[:-1] + only_slips + tools[-1:]
    print(f"\n| Slip | {' | '.join(t.name for t in tools)} |\n|---{'|---' * len(tools)}|")
    with ThreadPoolExecutor(4) as pool:  # these aren't timed
        slips = [[pool.submit(slip_result, tool, slip) for tool in tools] for slip in SLIPS]
    for slip, futures in zip(SLIPS, slips):
        found = [f.result() for f in futures]
        print(f"| {slip.name} | {' | '.join(result for result, _ in found)} |")
        if args.verbose:
            for tool, (_, errors) in zip(tools, found):
                print("\n".join(f"  [{tool.name}] {e}" for e in errors[:5]))
    if failed:
        sys.exit("A task didn't end as it should")


if __name__ == "__main__":
    main()
