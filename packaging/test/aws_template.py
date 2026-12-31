#!/usr/bin/env python3
"""Check the CloudFormation templates of packaging/aws, and run the server as they define it.

usage: aws_template.py check                 rules that cfn-lint doesn't know
       aws_template.py run <image>           the server's container against a fake AWS, in Docker

Needs PyYAML. `run` also needs Docker, and pulls the image of moto, which stands in for S3 and ECS.
"""

import hashlib
import http.client
import io
import json
import pathlib
import re
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.request

import yaml

FOLDER = pathlib.Path(__file__).resolve().parent.parent / "aws"


class Loader(yaml.SafeLoader):
    """Reads `!Ref x` as {"Ref": "x"}, and `!Sub x` as {"Fn::Sub": "x"}"""


def intrinsic(loader, suffix, node):
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
        if suffix == "GetAtt":
            value = value.split(".", 1)
    elif isinstance(node, yaml.SequenceNode):
        value = loader.construct_sequence(node, deep=True)
    else:
        value = loader.construct_mapping(node, deep=True)
    return {suffix if suffix in ("Ref", "Condition") else f"Fn::{suffix}": value}


Loader.add_multi_constructor("!", intrinsic)


def load(name):
    return yaml.load((FOLDER / name).read_text(), Loader)


def walk(value, path=()):
    yield path, value
    items = value.items() if isinstance(value, dict) else enumerate(value) if isinstance(value, list) else ()
    for k, v in items:
        yield from walk(v, (*path, k))


class Values:
    """What the intrinsic functions of the server's container answer for some parameters"""

    def __init__(self, template, parameters):
        self.template = template
        self.values = {k: p["Default"] for k, p in template["Parameters"].items() if "Default" in p}
        self.values.update(parameters)
        missing = template["Parameters"].keys() - self.values.keys()
        assert not missing, f"no values for {missing}"
        self.values.update({"AWS::Region": "us-east-1", "AWS::Partition": "aws", "AWS::AccountId": "123456789012"})

    def ref(self, name):
        if name in self.values:
            return self.values[name]
        assert name.split(".")[0] in self.template["Resources"], f"unknown name {name}"
        return re.sub(r"[^a-z0-9]+", "-", name.lower())

    def condition(self, name):
        def test(c):
            (f, args), = c.items()
            if f == "Fn::Not":
                return not test(args[0])
            assert f == "Fn::Equals", f
            return self.of(args[0]) == self.of(args[1])
        return test(self.template["Conditions"][name])

    def of(self, value):
        if isinstance(value, list):
            return [self.of(v) for v in value]
        if not isinstance(value, dict):
            return value
        (f, args), = value.items()
        if f == "Ref":
            return self.ref(args)
        if f == "Fn::If":
            return self.of(args[1] if self.condition(args[0]) else args[2])
        if f == "Fn::Join":
            return args[0].join(self.of(args[1]))
        if f == "Fn::FindInMap":
            name, top, second = self.of(args)
            return self.template["Mappings"][name][str(top)][second]
        assert f == "Fn::Sub", f
        text, own = (args, {}) if isinstance(args, str) else args
        own = {k: self.of(v) for k, v in own.items()}
        text = re.sub(r"\$\{([^!}]+)\}", lambda m: str(own[m[1]] if m[1] in own else self.ref(m[1])), text)
        return text.replace("${!", "${")


def server_container(parameters):
    template = load("wvlet.yaml")
    c, = template["Resources"]["ServerTask"]["Properties"]["ContainerDefinitions"]
    values = Values(template, parameters)
    return c["EntryPoint"] + c["Command"], {e["Name"]: values.of(e["Value"]) for e in c["Environment"]}


PARAMETERS = {
    "VpcId": "vpc-1", "SubnetIds": ["subnet-1", "subnet-2"], "ClientCidr": "10.0.0.0/8",
    "DomainName": "wvlet.example.com", "CertificateArn": "arn:aws:acm:us-east-1:123456789012:certificate/1",
    "OidcIssuer": "https://idp.example.com", "OidcClientId": "wvlet", "AdminUser": "admin@example.com",
    "Image": "wvlet:test",
}


def check():
    for file in ("network.yaml", "wvlet.yaml"):
        template = load(file)
        for path, value in walk(template):
            key = path[-1] if path else ""
            where = f"{file}: {'.'.join(map(str, path))}"
            assert not (key == "MapPublicIpOnLaunch" and value), where
            assert not (key == "AssignPublicIp" and value != "DISABLED"), where
            assert not (key in ("SecretString", "NoEcho")), f"{where}: AWS has to make the secret"
            if key == "CidrIp" and value == "0.0.0.0/0":
                assert "SecurityGroupEgress" in path, where
            if key == "Statement":
                for s in value:
                    actions = s["Action"] if isinstance(s["Action"], list) else [s["Action"]]
                    if s["Effect"] == "Allow":
                        assert not any("*" in a for a in actions), where
                        everything = s.get("Resource") == "*" and "Condition" not in s
                        assert not everything or actions == ["ecr:GetAuthorizationToken"], where
        for name, r in template["Resources"].items():
            # What AWS assumes for a missing key of these is public
            if r["Type"] == "AWS::ElasticLoadBalancingV2::LoadBalancer":
                assert r["Properties"].get("Scheme") == "internal", name
                idle = {a["Key"]: a["Value"] for a in r["Properties"]["LoadBalancerAttributes"]}
                source = (FOLDER / "../../wvlet-server/src/main/scala/wvlet/lang/server/WvletServer.scala").read_text()
                kept = int(re.search(r"IdleConnectionMillis: Int = ([\d_]+)", source)[1]) / 1000
                assert int(idle["idle_timeout.timeout_seconds"]) < kept, "the server closes connections first"
            if r["Type"] == "AWS::S3::Bucket":
                assert r["DeletionPolicy"] == r["UpdateReplacePolicy"] == "Retain", name
                assert r["Properties"].get("PublicAccessBlockConfiguration") == dict.fromkeys(
                    ("BlockPublicAcls", "BlockPublicPolicy", "IgnorePublicAcls", "RestrictPublicBuckets"), True), name

    for more in ({}, {"OidcCliClientId": "wvlet-cli", "WorkerCapacity": "FARGATE_SPOT", "MaxWorkers": 9}):
        _, env = server_container({**PARAMETERS, **more})
        files = {k: json.loads(v) for k, v in env.items()}
        assert files["SERVER"].get("oidcCliClientId") == more.get("OidcCliClientId")
        assert files["SERVER"]["clusterWorkers"] == f"0-{more.get('MaxWorkers', 4)}"
        assert files["WORKERS"]["subnets"] == ["subnet-1", "subnet-2"]
        assert files["WORKERS"]["cpus"] == 8
        state = files["SERVER"]["stateStore"]
        tables = files["LOCATIONS"]["locations"]["tables"]["path"]
        assert files["PROFILES"]["profiles"][0]["connectors"][0]["properties"]["lstore"].startswith(tables)
        assert not state.startswith(tables.split("tables/")[0]), "the state has a bucket of its own"
        granted = [g["on"] for g in files["ACCESS"]["grants"]]
        assert not any("location" in g for g in granted), "a grant on tables opens the files of all tables"
    for cpus in load("wvlet.yaml")["Parameters"]["ServerCpus"]["AllowedValues"]:
        _, env = server_container({**PARAMETERS, "ServerCpus": cpus})
        queues, slots = json.loads(env["QUEUES"])["queues"], json.loads(env["SERVER"])["maxRunningQueries"]
        for queue in ("orgs", "flows"):
            org, every = queues[queue]["queues"]["${org}"], queues[queue]
            assert org["maxRunning"] < every["maxRunning"], "one org would keep the others waiting"
            assert org["maxQueued"] < every["maxQueued"], "one org would get the jobs of others refused"
        org = queues["orgs"]["queues"]["${org}"]["maxRunning"]
        assert org >= max(2, cpus // 2), "one org runs less than without queues, or its users don't take turns"
        for limit, server in (("maxRunning", slots), ("maxQueued", 1000)):
            assert sum(q[limit] for q in queues.values()) == server, "a queue would take the room of another"
    print("The templates keep the rules")


def docker(*args):
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()


def get(url):
    try:
        with urllib.request.urlopen(url, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except OSError as e:
        return 0, str(e)


def post(key, path, body):
    r = urllib.request.Request(f"http://127.0.0.1:19090{path}", json.dumps(body).encode(),
                               {"Content-Type": "application/json", "Authorization": f"Bearer {key}"})
    try:
        with urllib.request.urlopen(r, timeout=60) as a:
            return json.loads(a.read())
    except urllib.error.HTTPError as e:
        # A page of a query that failed has an error status, and the error
        return json.loads(e.read())


def query(key, text):
    """All rows of a query, or the text of its error"""
    answer = post(key, "/v1/queries", {"query": text, "waitMillis": 30000})
    query_id, rows = answer["queryId"], answer.get("rows", [])
    while answer.get("nextPageToken"):
        answer = post(key, f"/v1/queries/{query_id}/results", {"pageToken": answer["nextPageToken"]})
        rows += answer.get("rows", [])
    return json.dumps(answer["error"]) if answer.get("error") else rows


def first_queries(bucket, is_first):
    """The page's steps from the first table to the second user's first query"""
    table, file = "from orders select id", f"from 's3://{bucket}/files/orders.json'"
    if is_first:
        assert "PERMISSION_DENIED" in query("alice", file)
        loaded = query("admin", f"{file} save to orders")
        assert isinstance(loaded, list), loaded
        assert "PERMISSION_DENIED" in query("alice", table)
        granted = query("admin", "grant read on table wvlet.main.orders to user 'alice@example.com'")
        assert isinstance(granted, list), granted
    for user in ("admin", "alice"):
        rows = query(user, table)
        assert rows == [[42]], rows
    assert "PERMISSION_DENIED" in query("alice", file)


def api(name, request):
    # The outer object has the parameters by name
    answer = post("admin", f"/wvlet.lang.api.v1.{name}", {"request": {"request": request}})
    assert "error" not in answer and "code" not in answer, answer
    return answer


def queue(path):
    return api("job.QueueApi/getQueue", {"path": path})


def wait_until(what, test):
    deadline = time.time() + 120
    while not test():
        assert time.time() < deadline, f"not within two minutes: {what}"
        time.sleep(0.5)


def flood(has_queues):
    """One org submits queries that never end, more than the server has slots. Then another org's
    query and a flow run start at once. Without the queues file the query waits, and flow runs don't"""
    def submit(user, text, session):
        return post(user, "/v1/queries", {"query": text, "sessionId": session})["queryId"]

    def status(user, query_id):
        return post(user, f"/v1/queries/{query_id}/status", {})["status"]

    slots = queue("")["maxRunning"]
    # range() needs a grant that the template gives to nobody
    values = ", ".join(f"[{i}]" for i in range(1000))
    joins = " ".join(f"cross join t as {name}" for name in "bcdef")
    endless = f"with t as {{ from [{values}] as v(i) }}\nfrom t as a {joins} agg max(a.i * b.i + c.i * d.i + e.i * f.i) as m"
    floods = [submit("alice", endless, f"flood-{i}") for i in range(slots + 4)]

    def running():
        states = [post("alice", f"/v1/queries/{q}/status", {}) for q in floods]
        ended = [s for s in states if s["status"] not in ("QUEUED", "RUNNING") and s["queryId"] not in stopped]
        assert not ended, f"the flood has to go on: {ended}"
        return [s["queryId"] for s in states if s["status"] == "RUNNING"]

    def stop(query_id):
        stopped.add(query_id)
        post("alice", f"/v1/queries/{query_id}/cancel", {})

    stopped = set()
    held = 2 if has_queues else slots
    wait_until("the flood runs", lambda: len(running()) == held)
    other = submit("gina", "select 1 as x", "other")
    flow = api("flow.FlowApi/startRun", {"flow": "tiny"})["runId"]

    def flow_state():
        return api("flow.FlowApi/getRun", {"runId": flow})["run"]["state"]

    wait_until("the flow run ends", lambda: flow_state() == "success")
    if has_queues:
        wait_until("the other org's query ends", lambda: status("gina", other) == "FINISHED")
        assert len(running()) == held, "the flood still has its slots, and no other"
        assert queue("orgs/main")["queued"] == len(floods) - held
        # Within the org, the next slot is for a user who has none, not for the rest of the flood
        colleague = submit("admin", "select 1 as x", "colleague")
        assert status("admin", colleague) == "QUEUED"
        stop(running()[0])
        wait_until("the colleague's query ends", lambda: status("admin", colleague) == "FINISHED")
    else:
        # Every slot is taken until a query is stopped, and the rest of the flood is next in line
        assert queue("")["running"] == slots
        assert status("gina", other) == "QUEUED"
        stop(running()[0])
        wait_until("the next one of the flood starts", lambda: len(running()) == slots)
        assert status("gina", other) == "QUEUED"
    # The last ones first, so that none starts meanwhile
    for q in reversed(floods):
        stop(q)
    wait_until("the other org's query ends", lambda: status("gina", other) == "FINISHED")


def run(image):
    net, aws, server = "wvlet-aws-test", "wvlet-aws-test-moto", "wvlet-aws-test-server"

    def clean():
        subprocess.run(["docker", "rm", "-f", server, aws], capture_output=True)
        subprocess.run(["docker", "network", "rm", net], capture_output=True)

    def start(has_queues=True, **parameters):
        # What CloudFormation passes on, with a new disk each time
        command, env = server_container({**PARAMETERS, "Image": image, **parameters})
        if not has_queues:
            command = [re.sub(r"\n.*server/queues\.jsonc", "", c) for c in command]
            assert not any("queues" in c for c in command), command
        # A second org may run queries too
        access = json.loads(env["ACCESS"])
        access["grants"].append({"privilege": "run_job", "on": "org globex", "to": "org globex"})
        env["ACCESS"] = json.dumps(access)
        env.update({
            "WVLET_CLUSTER_TOKEN": "0" * 64, "AWS_ENDPOINT_URL": f"http://{aws}:5000", "AWS_REGION": "us-east-1",
            "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
        })
        # The bucket of a host name such as databucket.s3.amazonaws.com is a folder here
        profiles = json.loads(env["PROFILES"])
        profiles["profiles"][0]["connectors"][0]["properties"]["s3PathStyle"] = True
        env["PROFILES"] = json.dumps(profiles)
        env["WORKERS"] = json.dumps({**json.loads(env["WORKERS"]), "endpoint": f"http://{aws}:5000"})
        flags = [x for k, v in env.items() for x in ("-e", f"{k}={v}")]
        docker("create", "--name", server, "--network", net, "-p", "127.0.0.1:19090:9090", *flags,
               "--entrypoint", command[0], image, *command[1:])
        # Keys stand in for the identity provider, which isn't here
        keys = {"keys": [
            {"sha256": hashlib.sha256(k.encode()).hexdigest(), "user": f"{k}@example.com", "org": org}
            for k, org in (("admin", "main"), ("alice", "main"), ("gina", "globex"))
        ]}
        text, files = json.dumps(keys).encode(), io.BytesIO()
        with tarfile.open(fileobj=files, mode="w") as t:
            for name, kind, size in ((".wvlet", tarfile.DIRTYPE, 0), (".wvlet/server", tarfile.DIRTYPE, 0),
                                     (".wvlet/server/api-keys.json", tarfile.REGTYPE, len(text))):
                entry = tarfile.TarInfo(name)
                entry.type, entry.size, entry.uid, entry.gid = kind, size, 1000, 1000
                entry.mode = 0o600 if size else 0o700
                t.addfile(entry, io.BytesIO(text))
        subprocess.run(["docker", "cp", "-", f"{server}:/home/wvlet"], input=files.getvalue(), check=True)
        with tarfile.open(fileobj=(work := io.BytesIO()), mode="w") as t:
            flow = b"flow tiny = {\n  stage one = from [[1]] as t(x)\n}\n"
            entry = tarfile.TarInfo("tiny.wv")
            entry.size, entry.mode = len(flow), 0o644
            t.addfile(entry, io.BytesIO(flow))
        subprocess.run(["docker", "cp", "-", f"{server}:/work"], input=work.getvalue(), check=True)
        docker("start", server)
        deadline = time.time() + 120
        while get("http://127.0.0.1:19090/ready")[0] != 200:
            state = docker("inspect", "-f", "{{.State.Running}}", server)
            assert state == "true" and time.time() < deadline, "the server didn't get ready"
            time.sleep(1)

    clean()
    try:
        docker("network", "create", net)
        docker("run", "-d", "--name", aws, "--network", net, "-p", "127.0.0.1:15000:5000", "motoserver/moto:5.1.18")
        deadline = time.time() + 60
        while get("http://127.0.0.1:15000/moto-api/")[0] != 200:
            assert time.time() < deadline, "moto didn't start"
            time.sleep(1)
        for bucket in ("statebucket", "databucket"):
            urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:15000/{bucket}", method="PUT"), timeout=10)
        put = urllib.request.Request("http://127.0.0.1:15000/databucket/files/orders.json", b'{"id": 42}',
                                     {"Content-Type": "application/json"}, method="PUT")
        urllib.request.urlopen(put, timeout=10)
        for host in range(2):
            start()
            status, text = get("http://127.0.0.1:19090/v1/auth/login-config")
            assert status == 200 and json.loads(text)["issuer"] == PARAMETERS["OidcIssuer"], text
            files = docker("exec", server, "sh", "-c", "cat ~/.wvlet/server/workers.jsonc; ls -l ~/.wvlet/server")
            assert re.search(r'"http://\d+\.\d+\.\d+\.\d+:9091"', files), files
            assert "-rw-------" in files and "rw-r--r--" not in files, files
            refused = urllib.request.Request("http://127.0.0.1:19090/v1/queries", b'{"query": "select 1"}',
                                             {"Content-Type": "application/json"})
            try:
                urllib.request.urlopen(refused, timeout=10)
                raise AssertionError("a query ran without a sign-in")
            except urllib.error.HTTPError as e:
                assert e.code == 401, e.code
            if host == 0:
                # A load balancer sends requests on connections that were idle for up to 5 minutes. The
                # server closed them after 30 seconds once
                kept = http.client.HTTPConnection("127.0.0.1", 19090, timeout=10)
                for pause in (0, 35):
                    time.sleep(pause)
                    kept.auto_open = pause == 0
                    kept.request("GET", "/health")
                    answer = kept.getresponse()
                    answer.read()
                    assert answer.status == 200, answer.status
                kept.close()
            first_queries("databucket", is_first=host == 0)
            _, listing = get("http://127.0.0.1:15000/statebucket?list-type=2")
            assert "wvlet/state/" in listing, listing
            if host == 0:
                changed = api("job.QueueApi/setLimits", {"path": "orgs/${org}", "maxQueued": 7})
                assert changed["isChanged"], changed
            else:
                assert queue("orgs/${org}")["maxQueued"] == 7, "a changed limit is lost with the host"
                reset = api("job.QueueApi/setLimits", {"path": "orgs/${org}", "reset": True})
                assert reset["maxQueued"] == 400, reset
            # The next one has a new disk, and goes on with the state
            docker("rm", "-f", server)
        for has_queues in (True, False):
            start(has_queues, ServerCpus=2)
            flood(has_queues)
            docker("rm", "-f", server)
        print("The server runs as the template defines it, also on a second host, and one org can't fill it")
    except BaseException:
        for name in (server, aws):
            r = subprocess.run(["docker", "logs", "--tail", "60", name], capture_output=True, text=True)
            print(f"--- {name}\n{r.stdout}{r.stderr}", file=sys.stderr)
        raise
    finally:
        clean()


if __name__ == "__main__":
    if sys.argv[1:] == ["check"]:
        check()
    elif len(sys.argv) == 3 and sys.argv[1] == "run":
        run(sys.argv[2])
    else:
        sys.exit(__doc__)
