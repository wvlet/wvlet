"""Records the workflow runs, jobs, steps, and logs of a GitHub repository. Read only, with the
login of the `gh` command. See design/monitoring.md"""
import collections
import concurrent.futures
import datetime
import json
import re
import subprocess
import threading
import time

from collect import MAX_STATEMENT, now, say, upsert

STATES = {"completed": "ended", "in_progress": "running"}  # the others wait
NO_JOBS = ("skipped", "startup_failure", "action_required", "deleted")
MAX_ATTEMPTS = 3  # for one run or log, so that a broken one doesn't hold back the others
SETTLE = 10 * 60_000  # GitHub may complete the jobs and the log of a run a little after its end
MAX_LOG = 512 * 1024  # characters, from the end
MAX_FOUND = 1000  # GitHub returns no more runs than this for one search
PARALLEL = 6


class Unavailable(Exception):
    pass


class NotFound(Unavailable):
    pass


def millis(text):
    return text and int(datetime.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp() * 1000)


def iso(ms):
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def run_row(run, repository):
    pulls = run.get("pull_requests") or []
    return {"run_id": run["id"], "repository": repository, "workflow": run["name"] or run["path"], "event": run["event"],
            "branch": run["head_branch"], "commit_sha": run["head_sha"], "title": (run["display_title"] or "")[:300],
            "pr": pulls[0]["number"] if pulls else None, "attempt": run["run_attempt"],
            "state": STATES.get(run["status"], "waiting"), "conclusion": run["conclusion"] or "",
            "created_at": millis(run["created_at"]), "started_at": millis(run["run_started_at"]),
            "updated_at": millis(run["updated_at"])}


def job_rows(job, workflow):
    state = STATES.get(job["status"], "waiting")
    row = {"job_id": job["id"], "run_id": job["run_id"], "workflow": workflow, "name": job["name"],
           "attempt": job["run_attempt"], "runner": job["runner_name"] or "", "labels": ", ".join(job["labels"]),
           "state": state, "conclusion": job["conclusion"] or "", "queued_at": millis(job["created_at"]),
           # GitHub gives a waiting job a start time too
           "started_at": None if state == "waiting" else millis(job["started_at"]),
           "ended_at": millis(job["completed_at"])}
    steps = [{"job_id": job["id"], "number": s["number"], "name": s["name"][:200],
              "state": STATES.get(s["status"], "waiting"), "conclusion": s["conclusion"] or "",
              "started_at": millis(s["started_at"]), "ended_at": millis(s["completed_at"])}
             for s in job.get("steps") or []]
    return row, steps


def size(text):
    """The bytes of a text in a request"""
    return len(json.dumps(text, ensure_ascii=False).encode())


def statements(table, keys, rows):
    """Upserts that each fit in a request"""
    if not rows:
        return []
    found = upsert(table, keys, rows)
    if len(rows) > 1 and any(size(s) > MAX_STATEMENT - 1000 for s in found):
        half = len(rows) // 2
        return statements(table, keys, rows[:half]) + statements(table, keys, rows[half:])
    return found


def log_parts(text):
    """(parts, whether the start was cut): text without colors, in pieces that fit in a request"""
    text = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]|[\x00-\x08\x0b-\x1f\x7f]", "", text)
    cut = len(text) > MAX_LOG
    parts, part, total = [], [], 0
    for line in text[-MAX_LOG:].splitlines(keepends=True):
        for piece in (line[i:i + 5000] for i in range(0, len(line), 5000)):
            length = size(piece.replace("'", "''"))
            if total + length > MAX_STATEMENT - 2000:
                parts, part, total = parts + ["".join(part)], [], 0
            part.append(piece)
            total += length
    return parts + (["".join(part)] if part else []), cut


class GitHubApi:
    def __init__(self, repository):
        self.repository, self.remaining = repository, None

    def get(self, path, *options):
        """The body of an answer of the REST API"""
        try:
            done = subprocess.run(["gh", "api", "-i", *options, f"repos/{self.repository}/{path}"], capture_output=True, timeout=60)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise Unavailable(str(e))
        head, _, body = done.stdout.replace(b"\r\n", b"\n").partition(b"\n\n")
        left = re.search(rb"(?im)^x-ratelimit-remaining: (\d+)", head)
        if left:
            self.remaining = int(left[1])
        if done.returncode != 0:
            error = done.stderr.decode(errors="replace").strip()[-300:] or f"exit code {done.returncode}"
            raise (NotFound if re.search("HTTP 4(04|10)", error) else Unavailable)(error)
        return body.decode(errors="replace")

    def json(self, path):
        return json.loads(self.get(path))


class GitHub(threading.Thread):
    """Each cycle records the runs that changed, then spends what is left of the budget on older ones.
    What is done is known from the tables alone, so a restart continues where the last one stopped"""

    def __init__(self, config, server, stopping, api=None):
        super().__init__(daemon=True)
        self.name_, self.repository = config.get("name", "github"), config["repository"]
        self.interval, self.days = config.get("interval", 60), config.get("days", 14)
        # Calls per hour left to the other users of the login
        self.reserve = config.get("reserve", 2500)
        self.server, self.api = server, api or GitHubApi(self.repository)
        self.stopping = stopping
        self.known, self.reachable = {}, None  # run id -> what was recorded last
        self.failures = collections.Counter()  # by run id and job id
        self.workers = concurrent.futures.ThreadPoolExecutor(PARALLEL)

    def run(self):
        while not self.stopping.is_set():
            begin = time.time()
            try:
                self.cycle()
                if self.reachable is not True:
                    say(self.name_, "is recorded")
                self.reachable = True
            except (Unavailable, OSError, ValueError, KeyError) as e:
                if self.stopping.wait(0.5):
                    return  # Ctrl-C also ends gh. GitHub is fine
                if self.reachable is not False:
                    say(self.name_, "can't be recorded now, will retry:", repr(e))
                self.reachable = False
                self.source(reachable=False, checked_at=now(), error=str(e)[-300:])
            self.stopping.wait(max(1, self.interval - (time.time() - begin)))

    def source(self, **values):
        try:
            self.write("sources", ["name"], [{"name": self.name_, "kind": "ci", **values}])
        except (OSError, ValueError):
            pass  # the next cycle reports it

    def write(self, table, keys, rows):
        for statement in statements(table, keys, rows):
            self.server.run(statement)

    def cycle(self):
        begin = now()
        if not self.known:
            for r in self.server.read("from monitor.ci_runs where state != 'ended' select run_id, updated_at, state"):
                self.known[r["run_id"]] = (r["updated_at"], r["state"])
        self.follow_live_runs()
        self.source(reachable=True, checked_at=now(), last_seen_at=begin, error="")
        self.list_missed_runs(begin)
        self.fetch_logs()
        self.fetch_older_jobs(begin)

    def follow_live_runs(self):
        found = {}
        # The last two find old runs that someone started again
        for query in ("", "&status=in_progress", "&status=queued"):
            for run in self.api.json(f"actions/runs?per_page=100{query}")["workflow_runs"]:
                found.setdefault(run["id"], run)
        for run_id in [i for i, (_, state) in self.known.items() if state != "ended" and i not in found]:
            try:
                found[run_id] = self.api.json(f"actions/runs/{run_id}")
            except NotFound:
                self.record_deleted(run_id)
        rows = [run_row(r, self.repository) for r in found.values()]
        changed = [r for r in rows if self.known.get(r["run_id"]) != (r["updated_at"], r["state"])]
        self.write("ci_runs", ["run_id"], changed)
        ended = {r["run_id"] for r in changed}
        # The jobs of a run change without the run changing
        self.record_jobs([r for r in rows if r["state"] != "ended" or
                          (r["run_id"] in ended and self.known.get(r["run_id"], (0, "ended"))[1] != "ended")])
        self.known = {r["run_id"]: (r["updated_at"], r["state"]) for r in rows}

    def record_jobs(self, runs):
        """Records the jobs of runs, and which ended runs are complete"""
        errors = [e for e in self.workers.map(self.try_record_jobs_of, runs) if e]
        if errors and len(errors) == len(runs):
            raise errors[0]  # not the fault of one run

    def record_deleted(self, run_id):
        self.write("ci_runs", ["run_id"], [{"run_id": run_id, "state": "ended", "conclusion": "deleted"}])

    def try_record_jobs_of(self, run):
        try:
            if not self.stopping.is_set():
                self.record_jobs_of(run)
        except NotFound:
            self.record_deleted(run["run_id"])
        except Unavailable as e:
            self.failures[run["run_id"]] += 1
            return e

    def record_jobs_of(self, run):
        complete = True
        if run["conclusion"] not in NO_JOBS:
            jobs, page = [], 1
            while True:
                answer = self.api.json(f"actions/runs/{run['run_id']}/jobs?filter=all&per_page=100&page={page}")
                jobs += answer["jobs"]
                if len(jobs) >= answer["total_count"] or not answer["jobs"]:
                    break
                page += 1
            found = [job_rows(j, run["workflow"]) for j in jobs]
            self.write("ci_jobs", ["job_id"], [row for row, _ in found])
            self.write("ci_steps", ["job_id", "number"], [s for _, steps in found for s in steps])
            complete = all(row["state"] == "ended" for row, _ in found) or run["updated_at"] < now() - SETTLE
        if run["state"] == "ended" and complete:
            self.write("ci_runs", ["run_id"], [{"run_id": run["run_id"], "jobs_recorded_at": run["updated_at"]}])

    def list_missed_runs(self, until):
        """Lists the runs since the last complete list, as the collector may have been off"""
        last = self.server.read(f"from monitor.sources where name = '{self.name_}' select synced_at")
        since = last[0]["synced_at"] if last and last[0]["synced_at"] else until - self.days * 86_400_000
        if until - since > 10 * 60_000:
            # One more day finds runs that were started again meanwhile
            self.list_runs(max(since - 86_400_000, until - self.days * 86_400_000), until)
            self.source(synced_at=until)

    def list_runs(self, since, until):
        path = f"actions/runs?per_page=100&created={iso(since)}..{iso(until)}"
        first = self.api.json(path)
        if first["total_count"] >= MAX_FOUND and until - since > 60_000:
            middle = (since + until) // 2
            self.list_runs(since, middle)
            return self.list_runs(middle, until)
        pages = range(2, min(10, -(-first["total_count"] // 100)) + 1)
        for answer in [first, *self.workers.map(lambda p: self.api.json(f"{path}&page={p}"), pages)]:
            self.write("ci_runs", ["run_id"], [run_row(r, self.repository) for r in answer["workflow_runs"]])

    def spare(self):
        return self.api.remaining is None or self.api.remaining > self.reserve

    def fetch_older_jobs(self, begin):
        skipped, tried = ", ".join(f"'{c}'" for c in NO_JOBS), set()
        while self.spare() and not self.stopping.is_set() and now() - begin < self.interval * 900:
            broken = tried | {i for i, n in self.failures.items() if n >= MAX_ATTEMPTS}
            runs = self.server.read(
                "from monitor.ci_runs where state = 'ended' and "
                "(jobs_recorded_at is null or jobs_recorded_at < updated_at) "
                f"and conclusion not in ({skipped}) and run_id not in ({', '.join(map(str, sorted(broken | {0})))}) "
                "select run_id, workflow, state, conclusion, updated_at, created_at order by created_at desc limit 60")
            if not runs:
                return
            self.record_jobs(runs)
            # Those that aren't complete yet wait for the next cycle
            tried = {r["run_id"] for r in runs}

    def fetch_logs(self):
        """Fetches the logs that someone asked for, and those of jobs that failed in the last day"""
        self.server.run(
            "append to monitor.ci_logs on job_id { from monitor.ci_jobs "
            f"where conclusion = 'failure' and ended_at > {now() - 86_400_000} "
            "where job_id not in (from monitor.ci_logs select job_id) "
            f"select job_id, state = 'requested', requested_at = {now()} }}")
        for row in self.server.read("from monitor.ci_logs where state = 'requested' select job_id "
                                    "order by job_id desc limit 20"):
            if self.stopping.is_set():
                return
            self.fetch_log(row["job_id"])

    def fetch_log(self, job_id):
        try:
            parts, cut = log_parts(self.api.get(f"actions/jobs/{job_id}/logs", "--allow-escape-sequences"))
        except Unavailable as e:
            if self.stopping.is_set():
                return
            self.failures[job_id] += 1
            job = self.server.read(f"from monitor.ci_jobs where job_id = {job_id} select state, ended_at")
            settled = not job or job[0]["state"] == "ended" and job[0]["ended_at"] < now() - SETTLE
            gone = settled if isinstance(e, NotFound) else self.failures[job_id] >= MAX_ATTEMPTS
            # Otherwise it stays requested, and the next cycle tries again
            self.write("ci_logs", ["job_id"], [{"job_id": job_id, "error": str(e), "state": "missing" if gone else None,
                                                "fetched_at": now() if gone else None}])
            return
        for i, text in enumerate(parts):
            self.write("ci_log_parts", ["job_id", "part"], [{"job_id": job_id, "part": i, "fetched_at": now(), "text": text}])
        self.write("ci_logs", ["job_id"], [{"job_id": job_id, "state": "stored", "fetched_at": now(), "error": "",
                                            "parts": len(parts), "truncated": cut}])
