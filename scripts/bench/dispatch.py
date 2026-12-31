#!/usr/bin/env python3
"""Measures the same queries on Wvlet (this machine, or a cluster of two), Trino, and Hive on Tez,
for DispatchReplay, which compares policies that choose among them. See design/dispatch.md,
"Four engines".

  dispatch.py setup                   link the tables' files into folders, and write the settings
  dispatch.py run <engine> <list>     start the engine on both hosts, run the list, and stop it
                                      `auto` lets the server choose between local and cluster, with
                                      trials, from its own runs. Its first host has two heaps of
                                      --memory, so compare it with runs at the same --memory
  dispatch.py stop                    stop what a killed run left

<list> is comma-separated <suite>-<scale>[/<query>], such as tpch-10 or tpcds-100/q03.

Needs Linux, two hosts that reach each other over ssh, the same data files on both, Docker with
apache/hive, a Trino server's folder, a JDK 25, `./sbt cli/pack`, and a jar of the server's test
classes. Hive runs on YARN and HDFS from its image. Nothing here is protected: the engines listen on
the link between the hosts, so use it only where nobody else can reach them.
"""
import argparse, csv, json, os, re, shutil, signal, subprocess, sys, time

p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("command", choices=["setup", "run", "stop"])
p.add_argument("args", nargs="*")
p.add_argument("--dir", required=True, help="folder of this benchmark, at the same path on both hosts")
p.add_argument("--data", action="append", default=[], metavar="SUITE-SCALE=FOLDER", help="folder of <table>.parquet files")
p.add_argument("--hosts", required=True, help="addresses of this host and the other one, comma-separated")
p.add_argument("--ssh", required=True, help="ssh name of the other host")
p.add_argument("--pack", required=True)
p.add_argument("--bench-jar", required=True)
p.add_argument("--jdk", required=True)
p.add_argument("--trino", required=True)
p.add_argument("--spec", required=True, help="spec folder of the repository")
p.add_argument("--hive-image", default="apache/hive:4.2.1")
p.add_argument("--memory", type=int, default=64, help="GB for the engine on each host")
p.add_argument("--server-memory", type=int, help="GB for the server instead (default: --memory where it runs queries, or 16)")
p.add_argument("--worker-java", default="", help="more JVM options for the workers")
p.add_argument("--server-java", default="", help="more JVM options for the server")
p.add_argument("--list", help="run the lines of this file in the form of list-<engine>.tsv, such as the sequence of another run")
p.add_argument("--rounds", type=int, default=3)
p.add_argument("--limit", type=int, default=600, help="seconds per query")
p.add_argument("--no-warm-up", action="store_true", help="for data larger than the memory")
p.add_argument("--out", default="runs.jsonl")
p.add_argument("--parameters", choices=["old", "new", "newest"], default="old", help="which parameter sets of the queries")
o = p.parse_args()

D = os.path.abspath(o.dir)
HOSTS = o.hosts.split(",")
MASTER = HOSTS[0]
JAVA = f"{o.jdk}/bin/java"
CP = f"{os.path.abspath(o.pack)}/lib/*"
TRINO, CLUSTER, HIVE = 7611, 7612, 7613
TOKEN = "dispatch-bench"
CORES = os.cpu_count()

# TPC-H 2.4: the values that the specification lets vary, as (text in spec/tpch, other values)
# The parameters of each query: those of the spec folder, then other sets, which replace them. The
# sets `old` were used to develop the policy, and `new` and `newest` (TPC-DS only) to confirm it
TPCH = {
    "q1": [("1998-09-02", "1998-08-15", "1998-09-28", "1998-09-10", "1998-08-28")],
    "q2": [("p_size = 15", "p_size = 38", "p_size = 7", "p_size = 24", "p_size = 41"), ("BRASS", "TIN", "STEEL", "COPPER", "NICKEL"), ("EUROPE", "ASIA", "AMERICA", "AFRICA", "MIDDLE EAST")],
    "q3": [("BUILDING", "MACHINERY", "HOUSEHOLD", "AUTOMOBILE", "FURNITURE"), ("1995-03-15", "1995-03-05", "1995-03-28", "1995-03-10", "1995-03-21")],
    "q4": [("1993-07-01", "1995-02-01", "1997-05-01", "1994-03-01", "1996-08-01"), ("1993-10-01", "1995-05-01", "1997-08-01", "1994-06-01", "1996-11-01")],
    "q5": [("ASIA", "AFRICA", "EUROPE", "AMERICA", "MIDDLE EAST"), ("1995-01-01", "1994-01-01x", "1997-01-01", "1996-01-01x", "1994-01-01x"), ("1994-01-01'", "1993-01-01'", "1996-01-01'", "1995-01-01'", "1993-01-01'")],
    "q6": [("1995-01-01", "1994-01-01x", "1997-01-01", "1996-01-01x", "1994-01-01x"), ("1994-01-01'", "1993-01-01'", "1996-01-01'", "1995-01-01'", "1993-01-01'"), ("0.05", "0.02", "0.07", "0.03", "0.06"), ("0.07\n", "0.04\n", "0.09\n", "0.05\n", "0.08\n"), ("< 24", "< 25", "< 24", "< 25", "< 24")],
    "q7": [("FRANCE", "JAPAN", "KENYA", "CHINA", "BRAZIL"), ("GERMANY", "INDIA", "PERU", "EGYPT", "CANADA")],
    "q8": [("AMERICA", "ASIA", "AFRICA", "EUROPE", "AFRICA"), ("BRAZIL", "INDIA", "KENYA", "ROMANIA", "MOROCCO"), ("ECONOMY ANODIZED STEEL", "SMALL PLATED COPPER", "PROMO BRUSHED NICKEL", "STANDARD POLISHED TIN", "MEDIUM ANODIZED BRASS")],
    "q9": [("green", "dim", "rosy", "navy", "peru")],
    "q10": [("1994-01-01", "1993-06-01", "1995-01-01", "1993-09-01", "1994-05-01"), ("1993-10-01", "1993-03-01", "1994-10-01", "1993-06-01", "1994-02-01")],
    "q11": [("GERMANY", "PERU", "CANADA", "JAPAN", "FRANCE")],
    "q12": [("MAIL", "RAIL", "AIR", "REG AIR", "FOB"), ("SHIP", "FOB", "TRUCK", "TRUCK", "RAIL"), ("1995-01-01", "1994-01-01x", "1997-01-01", "1996-01-01x", "1994-01-01x"), ("1994-01-01'", "1993-01-01'", "1996-01-01'", "1995-01-01'", "1993-01-01'")],
    "q13": [("special", "pending", "express", "unusual", "special"), ("requests", "accounts", "packages", "deposits", "packages")],
    "q14": [("1995-10-01", "1994-04-01", "1997-07-01", "1996-02-01", "1993-06-01"), ("1995-09-01", "1994-03-01", "1997-06-01", "1996-01-01", "1993-05-01")],
    "q15": [("1996-04-01", "1993-08-01", "1997-10-01", "1994-11-01", "1997-02-01"), ("1996-01-01", "1993-05-01", "1997-07-01", "1994-08-01", "1996-11-01")],
    "q16": [("Brand#45", "Brand#21", "Brand#53", "Brand#13", "Brand#34"), ("MEDIUM POLISHED", "STANDARD BURNISHED", "LARGE BRUSHED", "ECONOMY PLATED", "SMALL ANODIZED")],
    "q17": [("Brand#23", "Brand#42", "Brand#15", "Brand#31", "Brand#54"), ("MED BOX", "JUMBO JAR", "LG CAN", "SM PACK", "WRAP CASE")],
    "q18": [("> 300", "> 313", "> 315", "> 312", "> 314")],
    "q19": [("Brand#12", "Brand#41", "Brand#55", "Brand#22", "Brand#43"), ("Brand#23", "Brand#14", "Brand#31", "Brand#51", "Brand#24"), ("Brand#34", "Brand#25", "Brand#52", "Brand#15", "Brand#33")],
    "q20": [("forest", "azure", "ivory", "salmon", "linen"), ("1995-01-01", "1994-01-01x", "1997-01-01", "1996-01-01x", "1994-01-01x"), ("1994-01-01'", "1993-01-01'", "1996-01-01'", "1995-01-01'", "1993-01-01'"), ("CANADA", "EGYPT", "IRAN", "PERU", "KENYA")],
    "q21": [("SAUDI ARABIA", "CHINA", "ROMANIA", "INDIA", "GERMANY")],
    "q22": [("'13', '31', '23', '29', '30', '18', '17'", "'20', '14', '32', '25', '11', '27', '33'", "'10', '22', '28', '16', '34', '19', '12'", "'15', '21', '26', '12', '24', '33', '30'", "'31', '19', '23', '13', '27', '10', '29'")],
}

# Of the TPC-DS queries without a year or month
TPCDS = {
    "q03": [("i_manufact_id = 128", "i_manufact_id = 436", "i_manufact_id = 77", "i_manufact_id = 212", "i_manufact_id = 350")],
    "q09": [("between 1 and 20", "between 2 and 19", "between 1 and 18", "between 3 and 20", "between 1 and 19")],
    "q24": [("'peach'", "'pale'", "'chiffon'", "'orchid'", "'saddle'")],
    "q28": [("between 0 and 5", "between 1 and 5", "between 0 and 4", "between 1 and 4", "between 0 and 3")],
    "q41": [("738", "700", "850", "780", "660")],
    "q44": [("ss_store_sk = 4", "ss_store_sk = 7", "ss_store_sk = 10", "ss_store_sk = 2", "ss_store_sk = 8")],
    "q84": [("'Edgewood'", "'Fairview'", "'Midway'", "'Oakland'", "'Riverside'"), ("38128", "30128", "50128", "20128", "44128")],
    "q88": [("hd_dep_count = 4", "hd_dep_count = 3", "hd_dep_count = 1", "hd_dep_count = 5", "hd_dep_count = 7")],
    "q90": [("hd_dep_count = 6", "hd_dep_count = 3", "hd_dep_count = 8", "hd_dep_count = 2", "hd_dep_count = 5")],
    "q93": [("'reason 28'", "'reason 30'", "'reason 12'", "'reason 21'", "'reason 7'")],
    "q96": [("t_hour = 20", "t_hour = 8", "t_hour = 16", "t_hour = 11", "t_hour = 14")],
}


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


def sh(cmd, check=True, **kw):
    return subprocess.run(cmd, shell=isinstance(cmd, str), check=check, text=True, **kw)


def other(cmd, check=True, **kw):
    return sh(["ssh", "-o", "BatchMode=yes", o.ssh, cmd], check=check, stdin=subprocess.DEVNULL, **kw)


def both(cmd, check=True):
    sh(cmd, check, stdin=subprocess.DEVNULL)
    other(cmd, check)


def wait(what, seconds, f):
    end = time.time() + seconds
    while not f():
        if time.time() > end:
            sys.exit(f"Timed out waiting for {what}")
        time.sleep(1)


def schema(data):
    return data.replace("-", "_")


def tables(data):
    return sorted(os.listdir(f"{D}/tables/{data}"))


YEAR = r"(?<![\d.])(199[89]|200[0-3])(?=['\-Q\s,)+]|$)"
MONTHS = r"(?<![\d.])(11[789]\d|12[012]\d)(?![\d.])"


def moved(text, years):
    text = re.sub(YEAR, lambda m: str(int(m[1]) + years), text)
    return re.sub(MONTHS, lambda m: str(int(m[1]) + 12 * years), text) if "month_seq" in text else text


def other_months(text, i):
    """The query for the next year (1) or the one before (2), within the five years of the sales, or
    for other years as a text that none of these has (3 and 4)"""
    years = [int(y) for y in re.findall(YEAR, text)]
    # Those that the query computes, such as 1999 + 1
    years += [int(y) + int(sign + n) for y, sign, n in re.findall(r"(?<![\d.])(199[89]|200[0-3]) *([+-]) *(1)\b", text)]
    if i > 2:
        years += [int(y) + int(n) for y, n in re.findall(r"(?<![\d.])(199[89]|200[0-3]) *\+ *([23])\b", text)]
        # The months count from 1900
        months = [int(m) for m in re.findall(MONTHS, text)] if "month_seq" in text else []
        read = years + [1900 + m // 12 for m in months] + [1901 + m // 12 for m in months if "+ 23" in text]
        used = {text, other_months(text, 1), other_months(text, 2)}
        steps = [s for s in (2, -2, 3, -3, 1, -1, 4, -4) if read and 1998 <= min(read) + s and max(read) + s <= 2002]
        found = [t for t in (moved(text, s) for s in steps) if t not in used]
        return found[i - 3] if len(found) > i - 3 else text
    step = {1: 1, 2: -1}[i]
    if "+ 23" in text and not years:
        # Two years of months, of which the later ones would be after the sales
        step = -i
    if years and not (1998 <= min(years) + step and max(years) + step <= 2002):
        # Two years the other way
        step *= -2
        if not (1998 <= min(years) + step and max(years) + step <= 2002):
            return text
    return moved(text, step)


def queries(data):
    suite, scale = data.split("-")
    names = sorted((f[:-3] for f in os.listdir(f"{o.spec}/{suite}") if re.fullmatch(r"q\d+\.wv", f)), key=lambda q: int(q[1:]))
    if data == "tpch-1000":
        # Their rows grow with the scale, to more than the benchmark compares
        names = [q for q in names if q not in ("q11", "q20")]
    for q in names:
        text = open(f"{o.spec}/{suite}/{q}.wv").read()
        tpch = suite == "tpch"
        for i in {"old": (0, 1, 2) if tpch else (0,), "new": (3, 4) if tpch else (1, 2), "newest": () if tpch else (3, 4)}[o.parameters]:
            t = text
            for old, *new in (TPCH[q] if tpch else TPCDS.get(q, [])):
                if old not in t:
                    sys.exit(f"{q} has no {old!r}")
                # An x keeps a value from being replaced again by the next pair
                t = t.replace(old, new[i - 1]) if i else t
            if not tpch and i:
                t = other_months(t, i)
                if t == text:
                    print(f"{q} has no parameter to change")
                    continue
            t = re.sub(r"(\d)x'", r"\1'", t)
            if q == "q11" and suite == "tpch":
                t = t.replace("0.0001000000", f"{0.0001 / float(scale):.10f}")
            path = f"{D}/queries/{data}/{q}-p{i}.wv"
            write(path, t)
            yield f"{data}/{q}", f"p{i}", path


# The data sets whose tables an engine has, with statistics, by the file that lists them
def made(path):
    return json.load(open(path)) if os.path.exists(path) else []


TRINO_MADE, HIVE_MADE = f"{D}/trino/made.json", f"{D}/hive/work/made.json"


def setup():
    for d in o.data:
        data, folder = d.split("=")
        files = os.listdir(folder)
        other(f"test -d {folder}")
        # Files of an earlier setup would be read too. They are hard links to those in `folder`.
        # Trino's tables of them go too, as their columns may be others
        both(f"rm -rf {D}/tables/{data} {D}/trino-root/metastore/{schema(data)}")
        if os.path.exists(f"{D}/columns-{data}.json"):
            os.remove(f"{D}/columns-{data}.json")
        for path in (TRINO_MADE, HIVE_MADE):
            if data in made(path):
                write(path, json.dumps([x for x in made(path) if x != data]))
        for f in files:
            t = f.removesuffix(".parquet")
            if not t.startswith("_") and (f != t or os.path.isdir(f"{folder}/{f}")):
                from_ = f"{folder}/{f}" if f != t else f"{folder}/{f}/*.parquet"
                both(f"mkdir -p {D}/tables/{data}/{t} && ln -f {from_} {D}/tables/{data}/{t}/")
    profiles = []
    for data in sorted(os.listdir(f"{D}/tables")):
        s = schema(data)
        profiles += [
            {"name": f"wvlet-{data}", "connectors": [{"name": "wvlet", "type": "wvlet", "default": True, "properties": {
                "tables": {t: f"{D}/tables/{data}/{t}" for t in tables(data)}}}]},
            {"name": f"trino-{data}", "connectors": [{"name": "trino", "type": "trino", "default": True, "user": "bench", "password": "",
                "host": f"{MASTER}:{TRINO}", "catalog": "hive", "schema": s, "properties": {"useSSL": False}}]},
            {"name": f"hive-{data}", "connectors": [{"name": "hive", "type": "hive", "default": True, "user": "hive",
                "host": MASTER, "port": HIVE, "schema": s}]}]
    write(f"{D}/home/.wvlet/profiles.json", json.dumps({"profiles": profiles}, indent=1))
    os.makedirs(f"{D}/work", exist_ok=True)


def java(main, *args, heap="4g", **kw):
    return sh([JAVA, f"-Xmx{heap}", f"-Duser.home={D}/home", "-cp", f"{CP}:{os.path.abspath(o.bench_jar)}", main, *args],
              env={**os.environ, "JAVA_HOME": o.jdk, "WVLET_HOME": f"{D}/home/.wvlet"}, cwd=f"{D}/work", stdin=subprocess.DEVNULL, **kw)


def columns(data):
    """The columns of each table with their SQL types, as the Wvlet engine reads the files"""
    cache = f"{D}/columns-{data}.json"
    if not os.path.exists(cache):
        found = {}
        for t in tables(data):
            out = java("wvlet.lang.cli.WvletMain", "run", "-p", f"wvlet-{data}", "--format", "csv", f"describe from {t}", capture_output=True).stdout
            found[t] = [r[:2] for r in csv.reader(out.strip().splitlines()[1:])]
        write(cache, json.dumps(found))
    return json.load(open(cache))


def sql_type(t, varchar):
    t = t.lower().replace("[", "(").replace("]", ")")
    return {"long": "bigint", "string": varchar, "integer": "int"}.get(t, t)


# ---- Trino

def trino_etc(i):
    e = f"{D}/trino/{i}"
    return {
        f"{e}/config.properties": f"coordinator={str(i == 0).lower()}\n" + ("node-scheduler.include-coordinator=true\n" if i == 0 else "")
        + f"http-server.http.port={TRINO}\ndiscovery.uri=http://{MASTER}:{TRINO}\nquery.max-memory={o.memory}GB\n"
        f"query.max-memory-per-node={o.memory // 2}GB\n",
        f"{e}/node.properties": f"node.environment=bench\nnode.id=n{i}\nnode.data-dir={D}/trino/data{i}\nnode.internal-address={HOSTS[i]}\n",
        f"{e}/jvm.config": f"-server\n-Xmx{o.memory}G\n-XX:G1HeapRegionSize=32M\n-XX:+ExplicitGCInvokesConcurrent\n"
        "-XX:+ExitOnOutOfMemoryError\n-XX:ReservedCodeCacheSize=512M\n-Djdk.attach.allowAttachSelf=true\n-Dfile.encoding=UTF-8\n"
        "-XX:+EnableDynamicAgentLoading\n",
        f"{e}/log.properties": "io.trino=INFO\n",
        f"{e}/catalog/hive.properties": f"connector.name=hive\nhive.metastore=file\nhive.metastore.catalog.dir=local:///metastore\n"
        f"fs.local.enabled=true\nlocal.location={D}/trino-root\n",
    }


def trino_launcher(i, action):
    return (f"JAVA_HOME={o.jdk} PATH={o.jdk}/bin:$PATH {o.trino}/bin/launcher --etc-dir {D}/trino/{i} "
            f"--data-dir {D}/trino/data{i} --pid-file {D}/trino/{i}.pid --launcher-log-file {D}/trino/{i}.launcher.log "
            f"--server-log-file {D}/trino/{i}.server.log {action}")


def start_trino(datas):
    for i in (0, 1):
        for path, text in trino_etc(i).items():
            write(path, text)
    both(f"mkdir -p {D}/trino-root/metastore {D}/trino/data0 {D}/trino/data1; ln -sfn {D}/tables {D}/trino-root/tables")
    sh(f"rsync -a {D}/trino/1 {o.ssh}:{D}/trino/")
    sh(trino_launcher(0, "start"))
    other(trino_launcher(1, "start"))
    wait("two Trino nodes", 180, lambda: trino_rows("select count(*) from system.runtime.nodes where state = 'active'") == [[2]])
    for data in datas:
        if data in made(TRINO_MADE):
            continue
        s = schema(data)
        trino_rows(f"create schema if not exists hive.{s} with (location = 'local:///warehouse/{s}')")
        for t, cs in columns(data).items():
            trino_rows(f"create table if not exists hive.{s}.{t} ({', '.join(c + ' ' + sql_type(ty, 'varchar') for c, ty in cs)}) "
                       f"with (format = 'PARQUET', external_location = 'local:///tables/{data}/{t}')")
            trino_rows(f"analyze hive.{s}.{t}")
        write(TRINO_MADE, json.dumps([*made(TRINO_MADE), data]))


def trino_rows(sql):
    import urllib.request
    try:
        r = json.load(urllib.request.urlopen(urllib.request.Request(
            f"http://{MASTER}:{TRINO}/v1/statement", sql.encode(), {"X-Trino-User": "bench"}), timeout=30))
        rows = []
        while True:
            rows += r.get("data", [])
            if "error" in r:
                if "nodes" in sql:
                    return None
                sys.exit(f"{sql}: {r['error']['message']}")
            if "nextUri" not in r:
                return rows
            r = json.load(urllib.request.urlopen(r["nextUri"], timeout=30))
    except OSError:
        if "runtime.nodes" in sql:
            return None
        raise


def stop_trino():
    sh(trino_launcher(0, "stop"), check=False)
    other(trino_launcher(1, "stop"), check=False)


# ---- Hive on Tez, YARN, and HDFS

OPENS = " ".join(f"--add-opens=java.base/{x}=ALL-UNNAMED" for x in (
    "java.lang", "java.util", "java.io", "java.net", "java.nio", "java.util.concurrent", "java.util.concurrent.atomic",
    "java.util.regex", "java.lang.reflect", "java.text", "sun.nio.ch"))


def site(values):
    return "<configuration>\n" + "".join(
        f"<property><name>{k}</name><value>{v}</value></property>\n" for k, v in values.items()) + "</configuration>\n"


def hive_conf(i):
    me, c = HOSTS[i], f"{D}/hive/conf{i}"
    container = 4096
    # The image's own jars, instead of an archive of Tez in HDFS
    tez_cp = ":".join(["/bench-conf", "/opt/tez/*", "/opt/tez/lib/*", *(
        f"/opt/hadoop/share/hadoop/{x}" for x in ("common/*", "common/lib/*", "hdfs/*", "hdfs/lib/*", "yarn/*", "yarn/lib/*", "mapreduce/*"))])
    return {
        f"{c}/core-site.xml": site({"fs.defaultFS": f"hdfs://{MASTER}:7620", "hadoop.tmp.dir": "/bench/tmp",
                                    "hadoop.proxyuser.hive.hosts": "*", "hadoop.proxyuser.hive.groups": "*"}),
        f"{c}/hdfs-site.xml": site({
            "dfs.replication": 1, "dfs.namenode.rpc-address": f"{MASTER}:7620", "dfs.namenode.http-address": f"{MASTER}:7621",
            "dfs.datanode.address": f"{me}:7622", "dfs.datanode.http.address": f"{me}:7623", "dfs.datanode.ipc.address": f"{me}:7624",
            "dfs.namenode.datanode.registration.ip-hostname-check": "false", "dfs.permissions.enabled": "false",
            "dfs.namenode.name.dir": "/bench/name", "dfs.datanode.data.dir": "/bench/data", "dfs.datanode.hostname": me}),
        f"{c}/yarn-site.xml": site({
            "yarn.resourcemanager.hostname": MASTER, "yarn.resourcemanager.address": f"{MASTER}:7630",
            "yarn.resourcemanager.scheduler.address": f"{MASTER}:7631", "yarn.resourcemanager.resource-tracker.address": f"{MASTER}:7632",
            "yarn.resourcemanager.admin.address": f"{MASTER}:7633", "yarn.resourcemanager.webapp.address": f"{MASTER}:7634",
            "yarn.nodemanager.hostname": me, "yarn.nodemanager.address": f"{me}:7635", "yarn.nodemanager.localizer.address": f"{me}:7636",
            "yarn.nodemanager.webapp.address": f"{me}:7637", "yarn.nodemanager.aux-services": "mapreduce_shuffle",
            "yarn.nodemanager.aux-services.mapreduce_shuffle.class": "org.apache.hadoop.mapred.ShuffleHandler",
            "mapreduce.shuffle.port": 7638, "yarn.nodemanager.resource.memory-mb": o.memory * 1024,
            "yarn.nodemanager.resource.cpu-vcores": CORES, "yarn.scheduler.minimum-allocation-mb": 1024,
            "yarn.scheduler.maximum-allocation-mb": o.memory * 1024, "yarn.nodemanager.vmem-check-enabled": "false",
            "yarn.nodemanager.pmem-check-enabled": "true", "yarn.nodemanager.local-dirs": "/bench/nm-local",
            "yarn.nodemanager.log-dirs": "/bench/nm-logs", "yarn.nodemanager.disk-health-checker.max-disk-utilization-per-disk-percentage": 99,
            "yarn.nodemanager.env-whitelist": "JAVA_HOME,HADOOP_COMMON_HOME,HADOOP_HDFS_HOME,HADOOP_CONF_DIR,HADOOP_YARN_HOME,HADOOP_HOME,PATH",
            "yarn.application.classpath": "/bench-conf,/opt/hadoop/share/hadoop/common/*,/opt/hadoop/share/hadoop/common/lib/*,"
            "/opt/hadoop/share/hadoop/hdfs/*,/opt/hadoop/share/hadoop/hdfs/lib/*,/opt/hadoop/share/hadoop/yarn/*,/opt/hadoop/share/hadoop/yarn/lib/*,"
            "/opt/hadoop/share/hadoop/mapreduce/*,/opt/tez/*,/opt/tez/lib/*"}),
        f"{c}/capacity-scheduler.xml": site({
            "yarn.scheduler.capacity.root.queues": "default", "yarn.scheduler.capacity.root.default.capacity": 100,
            "yarn.scheduler.capacity.maximum-am-resource-percent": "0.5",
            "yarn.scheduler.capacity.resource-calculator": "org.apache.hadoop.yarn.util.resource.DefaultResourceCalculator"}),
        f"{c}/mapred-site.xml": site({"mapreduce.framework.name": "yarn", "mapreduce.job.counters.max": 10000, "mapreduce.shuffle.port": 7638}),
        f"{c}/tez-site.xml": site({
            # A plan with many stages fails at the default of 120
            "tez.counters.max": 10000, "tez.counters.max.groups": 3000,
            "tez.ignore.lib.uris": "true", "tez.local.mode": "false", "tez.cluster.additional.classpath.prefix": tez_cp, "tez.am.resource.memory.mb": 4096,
            "tez.am.launch.cmd-opts": f"-Xmx3200m {OPENS}", "tez.task.launch.cmd-opts": OPENS, "tez.staging-dir": "/tmp/tez",
            "tez.runtime.io.sort.mb": 1024, "tez.runtime.unordered.output.buffer.size-mb": 256,
            "tez.am.container.reuse.enabled": "true", "tez.session.am.dag.submit.timeout.secs": 1800}),
        f"{c}/hive-site.xml": site({
            "hive.server2.thrift.bind.host": MASTER, "hive.server2.thrift.port": HIVE, "hive.server2.enable.doAs": "false",
            "hive.server2.webui.host": "127.0.0.1", "hive.server2.webui.port": 0,
            "hive.server2.active.passive.ha.enable": "false", "hive.execution.engine": "tez", "hive.tez.container.size": container,
            "hive.tez.java.opts": f"-Xmx{container * 8 // 10}m {OPENS}", "hive.metastore.warehouse.dir": "/warehouse",
            "hive.metastore.warehouse.external.dir": "/warehouse", "hive.exec.scratchdir": "/tmp/hive", "hive.user.install.directory": "/user",
            "hive.exec.local.scratchdir": "/bench/hive-tmp", "hive.auto.convert.join.noconditionaltask.size": container * 1024 * 1024 // 3,
            "javax.jdo.option.ConnectionURL": "jdbc:derby:;databaseName=/bench/metastore;create=true",
            "hive.query.results.cache.enabled": "false", "hive.stats.fetch.column.stats": "true", "hive.vectorized.execution.enabled": "true",
            "hive.vectorized.execution.reduce.enabled": "true", "hive.cbo.enable": "true", "hive.exec.parallel": "true",
            "hive.server2.tez.default.queues": "default", "hive.server2.tez.initialize.default.sessions": "true",
            "hive.server2.tez.sessions.per.default.queue": 1, "hive.metastore.event.db.notification.api.auth": "false",
            "hive.security.authorization.enabled": "false"}),
        f"{c}/log4j.properties": "log4j.rootLogger=INFO,console\nlog4j.appender.console=org.apache.log4j.ConsoleAppender\n"
        "log4j.appender.console.layout=org.apache.log4j.PatternLayout\nlog4j.appender.console.layout.ConversionPattern=%d %p %c{1}: %m%n\n",
    }


def hive_container(i, name, command):
    env = " ".join(f"-e {k}='{v}'" for k, v in {
        "HADOOP_CONF_DIR": "/bench-conf", "HIVE_CONF_DIR": "/bench-conf", "TEZ_CONF_DIR": "/bench-conf", "HADOOP_USER_NAME": "hive",
        "HADOOP_HEAPSIZE_MAX": "4g" if name == "hs2" else "2g", "HADOOP_OPTS": OPENS, "HADOOP_LOG_DIR": "/bench/logs", "TZ": "UTC",
        "HADOOP_CLIENT_OPTS": "-Dhive.log.dir=/bench/logs", "HIVESERVER2_PID_DIR": "/tmp",
        "HADOOP_CLASSPATH": "/opt/tez/*:/opt/tez/lib/*"}.items())
    run = (f"docker run -d --rm --init --name dispatch-{name} --network host --user $(id -u):$(id -g) {env} "
           f"-v {D}/hive/conf{i}:/bench-conf:ro -v {D}/hive/work:/bench -v {D}/tables:{D}/tables:ro "
           f"-v /etc/passwd:/etc/passwd:ro -v {D}/hive/conf{i}/hosts:/etc/hosts:ro --entrypoint bash {o.hive_image} -c \"{command}\"")
    (sh if i == 0 else other)(run + " > /dev/null")


def beeline(sql, check=True):
    # beeline doesn't start without a terminal, on which docker puts the errors into the output. With
    # one it ignores the statements of a file (-f), and still returns 0
    r = sh(["docker", "exec", "-t", "-e", "TERM=xterm", "-e", "HOME=/tmp", "dispatch-hs2", "/opt/hive/bin/beeline",
            "-u", f"jdbc:hive2://{MASTER}:{HIVE}/default", "-n", "hive", "-e", sql],
           check=False, capture_output=True, stdin=subprocess.DEVNULL, timeout=600)
    ok = r.returncode == 0 and "Connected to: Apache Hive" in r.stdout and "Error:" not in r.stdout
    if check and not ok:
        sys.exit(f"{sql[:300]}: {r.stdout[-3000:]}")
    return ok, r.stdout


def start_hive(datas):
    # Tez's master tells its clients the address of the host's name, often 127.0.0.1 in the host's file
    names = [run("hostname").stdout.strip() for run in (lambda c: sh(c, capture_output=True), lambda c: other(c, capture_output=True))]
    hosts = "127.0.0.1 localhost\n" + "".join(f"{ip} {name}\n" for ip, name in zip(HOSTS, names))
    for i in (0, 1):
        write(f"{D}/hive/conf{i}/hosts", hosts)
        for path, text in hive_conf(i).items():
            write(path, text)
    both(f"mkdir -p {D}/hive/work/logs {D}/hive/work/tmp {D}/hive/work/hive-tmp")
    sh(f"rsync -a {D}/hive/conf1 {o.ssh}:{D}/hive/")
    # The image leaves out the pages of HDFS, without which its servers don't start
    both(f"mkdir -p {D}/hive/conf0/webapps/hdfs {D}/hive/conf1/webapps/datanode {D}/hive/conf0/webapps/datanode {D}/hive/conf1/webapps/static {D}/hive/conf0/webapps/static")
    log = "/bench/logs"
    if not os.path.exists(f"{D}/hive/work/name/current"):
        sh(f"docker run --rm --user $(id -u):$(id -g) -v /etc/passwd:/etc/passwd:ro -e HADOOP_CONF_DIR=/bench-conf -v {D}/hive/conf0:/bench-conf:ro "
           f"-v {D}/hive/work:/bench --entrypoint /opt/hadoop/bin/hdfs {o.hive_image} namenode -format -nonInteractive > {D}/hive/work/logs/format.log 2>&1")
    hive_container(0, "nn", f"exec /opt/hadoop/bin/hdfs namenode > {log}/nn.log 2>&1")
    hive_container(0, "rm", f"exec /opt/hadoop/bin/yarn resourcemanager > {log}/rm.log 2>&1")
    for i in (0, 1):
        hive_container(i, "dn", f"exec /opt/hadoop/bin/hdfs datanode > {log}/dn.log 2>&1")
        hive_container(i, "nm", f"exec /opt/hadoop/bin/yarn nodemanager > {log}/nm.log 2>&1")
    nodes = lambda: sh(["docker", "exec", "dispatch-rm", "/opt/hadoop/bin/yarn", "node", "-list"], check=False, capture_output=True).stdout
    wait("two YARN nodes", 180, lambda: nodes().count("RUNNING") == 2)
    sh(["docker", "exec", "dispatch-nn", "/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "wait"], capture_output=True)
    sh(["docker", "exec", "dispatch-nn", "/opt/hadoop/bin/hdfs", "dfs", "-mkdir", "-p", "/tmp/hive", "/tmp/tez", "/warehouse", "/user"])
    sh(["docker", "exec", "dispatch-nn", "/opt/hadoop/bin/hdfs", "dfs", "-chmod", "-R", "777", "/tmp", "/warehouse", "/user"])
    hive_container(0, "hs2", f"/opt/hive/bin/schematool -dbType derby -initOrUpgradeSchema > {log}/schema.log 2>&1; "
                   f"exec /opt/hive/bin/hive --skiphadoopversion --skiphbasecp --service hiveserver2 > {log}/hs2.log 2>&1")
    last = []
    def answers():
        last[:] = [beeline("select 1;", check=False)]
        return last[0][0]
    try:
        wait("HiveServer2", 240, answers)
    except SystemExit:
        print(last[0][1][-3000:], file=sys.stderr)
        raise
    for data in datas:
        if data not in made(HIVE_MADE):
            s = schema(data)
            beeline(f"create database if not exists {s};")
            for t, cs in columns(data).items():
                beeline(f"drop table if exists {s}.{t}; create external table {s}.{t} "
                        f"({', '.join(f'`{c}` ' + sql_type(ty, 'string') for c, ty in cs)}) stored as parquet location 'file://{D}/tables/{data}/{t}';"
                        f"analyze table {s}.{t} compute statistics; analyze table {s}.{t} compute statistics for columns;")
            write(HIVE_MADE, json.dumps([*made(HIVE_MADE), data]))


def stop_hive():
    both("docker rm -f dispatch-hs2 dispatch-nm dispatch-rm dispatch-dn dispatch-nn > /dev/null 2>&1; true", check=False)


# ---- Wvlet's workers

def start_workers():
    for i in (0, 1):
        cmd = (f"mkdir -p {D}/worker; cd {D}/worker; WVLET_CLUSTER_TOKEN={TOKEN} setsid nohup {JAVA} -Xmx{o.memory}g {o.worker_java} -Dwvlet.engine.optimizer.disabled=distributed_local_versions -cp '{CP}' "
               f"wvlet.lang.engine.distributed.ClusterWorkerMain --coordinator http://{MASTER}:{CLUSTER} --host {HOSTS[i]} --advertise {HOSTS[i]} "
               f"--slots {CORES // 2} --spool-dir {D}/worker/spool > {D}/worker/worker{i}.log 2>&1 < /dev/null & echo $! > {D}/worker/pid")
        (sh if i == 0 else other)(cmd)


def stop_workers():
    # Only the process that this script started
    both(f"[ ! -f {D}/worker/pid ] || {{ p=$(cat {D}/worker/pid); grep -qa ClusterWorkerMain /proc/$p/cmdline 2>/dev/null && kill $p; rm -f {D}/worker/pid; }}; true",
         check=False)


def stop():
    stop_workers()
    if os.path.exists(f"{D}/trino/0"):
        stop_trino()
    stop_hive()


def lost_a_host(engine):
    """Whether a process of the engine ended. Its own list of nodes shows that only minutes later"""
    if engine == "trino":
        checks = [trino_launcher(i, "status") + " > /dev/null 2>&1" for i in (0, 1)]
    elif engine == "hive":
        checks = [" && ".join(f"docker top dispatch-{c} > /dev/null 2>&1" for c in cs)
                  for cs in (("nn", "rm", "hs2", "dn", "nm"), ("dn", "nm"))]
    elif engine in ("cluster", "auto"):
        checks = [f"grep -qa ClusterWorkerMain /proc/$(cat {D}/worker/pid)/cmdline 2>/dev/null"] * 2
    else:
        return False
    if sh(checks[0], check=False).returncode != 0:
        return True
    for _ in range(5):
        code = other(checks[1], check=False).returncode
        if code != 255:
            return code != 0
        time.sleep(10)
    print(f"ssh doesn't reach {o.ssh}, so check there that {engine} ran until the end", file=sys.stderr)
    return False


def set_aside(engine, runs, before):
    """Moves the runs since `before` out of the results: some of them had one host only"""
    if os.path.exists(runs) and os.path.getsize(runs) > before:
        with open(runs, "r+b") as f, open(f"{runs}.lost-host", "ab") as lost:
            f.seek(before)
            lost.write(f.read())
            f.truncate(before)
        learned = ". The server also learned from them: go on with another --out" if engine == "auto" else ""
        print(f"{engine} ended on a host during the run, so its results are in {runs}.lost-host{learned}", file=sys.stderr)


def run(engine, wanted):
    datas = sorted({w.split("/")[0] for w in wanted}, key=lambda d: (int(d.split("-")[1]), d))
    lines = []
    for data in datas:
        only = {w.split("/")[1] for w in wanted if w.startswith(f"{data}/")}
        qs = [x for x in queries(data) if not only or x[0].split("/")[1] in only]
        unknown = only - {x[0].split("/")[1] for x in qs}
        if not o.list and (unknown or not qs):
            sys.exit(f"{data} has no query {', '.join(sorted(unknown)) or 'to run'} with --parameters {o.parameters}")
        profile = f"{engine if engine in ('trino', 'hive') else 'wvlet'}-{data}"
        # Round 0 warms up the engine and the page cache, and isn't replayed. Hive starts processes
        # for each query, so it needs only one
        warm = [x for n, x in enumerate(qs) if n == 0 or qs[n - 1][0] != x[0]][:1 if engine == "hive" else None]
        lines += [f"{t}\t{ps}\t{engine}\t{r}\t{profile}\t{f}" for r in range(1 if o.no_warm_up else 0, o.rounds + 1) for t, ps, f in (qs if r else warm)]
    listed = f"{D}/list-{engine}.tsv"
    os.makedirs(f"{D}/work", exist_ok=True)
    runs, code = f"{D}/{o.out}", 1
    before = os.path.getsize(runs) if os.path.exists(runs) else 0
    write(listed, open(o.list).read() if o.list else "\n".join(lines) + "\n")
    try:
        if engine == "trino":
            start_trino(datas)
        elif engine == "hive":
            start_hive(datas)
        elif engine in ("cluster", "auto"):
            start_workers()
        elif engine != "local":
            sys.exit(f"No engine {engine}")
        env = {**os.environ, "JAVA_HOME": o.jdk, "WVLET_HOME": f"{D}/home/.wvlet", "WVLET_CLUSTER_TOKEN": TOKEN, "BENCH_CLUSTER_HOST": MASTER}
        out = open(f"{D}/server-{engine}.log", "a")
        code = subprocess.run([JAVA, f"-Xmx{o.server_memory or (o.memory if engine in ('local', 'auto') else 16)}g", *o.server_java.split(), f"-Duser.home={D}/home",
                            # The copies of a file on two hosts may have other times
                            "-Dwvlet.engine.optimizer.disabled=distributed_local_versions", "-cp",
                            f"{CP}:{os.path.abspath(o.bench_jar)}", "wvlet.lang.server.DispatchBench", D, listed, runs, str(o.limit),
                            str(CLUSTER if engine in ("local", "cluster", "auto") else 0), str(2 if engine in ("cluster", "auto") else 0)],
                           env=env, cwd=f"{D}/work", stderr=out, stdin=subprocess.DEVNULL).returncode
    finally:
        # Also after a time limit, which a lost host often leads to
        if engine != "local":
            try:
                if lost_a_host(engine):
                    code = code or 1
                    set_aside(engine, runs, before)
            finally:
                stop()
    return code


# A time limit stops the client too, which would go on and record failures of an engine that is gone
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
if o.command == "setup":
    setup()
elif o.command == "stop":
    stop()
elif len(o.args) != 2:
    p.error("run needs an engine and a list")
else:
    sys.exit(run(o.args[0], o.args[1].split(",")))
