---
sidebar_label: Set Up a Server
description: "Set up a wvlet server for a team on one Linux host: tables, users, HTTPS, and a systemd service, with a check at each step."
---

# Set Up a Server

A wvlet server lets a team query the same data from the CLI, the [web UI](ui.md), and SDKs. The data and the database credentials stay on the server, and each person sees only what you grant. This guide sets one up on a Linux host that you manage, with users, HTTPS, and a service that restarts by itself.

To try a server on your own machine, run `wvlet server start` and open `http://localhost:9090`. It needs none of the steps below, because it accepts connections only from that machine. To run a server in your AWS account from a template, see [Run Wvlet on AWS](aws.md).

You need:

- A Linux host (x64 or arm64) with systemd, and `sudo` on it
- A host name that points to it, such as `wvlet.example.com`, with ports 80 and 443 open to your users

*Not released yet: newer than 2027.1.0 (the names of the server commands; see [`wvlet server`](cli-reference.md#wvlet-server) for those of 2027.1.0).*

## 1. Install Wvlet

Extract a [release package](install.md#release-packages) with a bundled runtime to `/opt/wvlet`, and create a user for the service. Use `linux-arm64` on an arm64 host.

```bash
sudo mkdir -p /opt/wvlet /etc/wvlet
sudo tar -xzf wvlet-cli-<version>-linux-x64.tar.gz -C /opt/wvlet --strip-components 1 --no-same-owner
sudo useradd --system --home-dir /var/lib/wvlet wvlet
sudo install -d -m 700 -o wvlet -g wvlet /var/lib/wvlet /var/lib/wvlet/.wvlet /var/lib/wvlet/.wvlet/server
/opt/wvlet/bin/wvlet --version
```

Only the service's user can read `/var/lib/wvlet`, which will hold credentials, everyone's queries, and results. The server looks for its profiles in `.wvlet/` there, and for its [settings](remote-server.md#server-settings) in `.wvlet/server/`.

## 2. Choose the data

The server's profile names the tables that people can query. This one serves a folder of Parquet, CSV, and JSON files as the catalog `company`. Each file or sub-folder becomes a table: `orders.parquet` is `orders`.

```json title='/var/lib/wvlet/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "default",
      "connectors": [
        {
          "name": "files",
          "type": "wvlet",
          "catalog": "company",
          "schema": "main",
          "properties": { "dataDir": "/srv/wvlet-data" }
        }
      ]
    }
  ]
}
```

The `wvlet` user must be able to read the folder.

- **Snowflake or Trino:** see [Snowflake and Trino connections](remote-server.md#snowflake-and-trino-connections) for the profile, and for how to limit the credential the server uses.
- **DuckDB or Snowflake:** install the driver once as the service's user, since a server doesn't download drivers: `sudo -u wvlet /opt/wvlet/bin/wvlet plugin install snowflake`.
- **Files on S3 or https:** allow their location with `"allowRemote": ["s3://my-bucket/data/"]` in the settings of [step 4](#4-run-it-as-a-service). See [Remote files](remote-server.md#remote-files).

## 3. Add users

Create an API key for yourself as the admin, and one for a first user. The server stores only the hash of each key, so save the keys that this prints:

```bash
ADMIN_KEY=$(openssl rand -base64 32)
ALICE_KEY=$(openssl rand -base64 32)
sha() { printf %s "$1" | sha256sum | cut -d' ' -f1; }

sudo tee /var/lib/wvlet/.wvlet/server/api-keys.json > /dev/null <<EOF
{
  "keys": [
    { "sha256": "$(sha "$ADMIN_KEY")", "user": "admin", "admin": true },
    { "sha256": "$(sha "$ALICE_KEY")", "user": "alice", "org": "acme" }
  ]
}
EOF
echo "admin: $ADMIN_KEY"
echo "alice: $ALICE_KEY"
```

Then say what users may do. This lets everyone in the org `acme` run queries and read every table of `company`:

```bash
sudo tee /var/lib/wvlet/.wvlet/server/access.json > /dev/null <<'EOF'
{
  "grants": [
    { "privilege": "run_job", "on": "org acme", "to": "org acme" },
    { "privilege": "read", "on": "catalog company", "to": "org acme" }
  ]
}
EOF
```

Only admins can query files by path. Other users read the tables you grant. See [Access control](remote-server.md#access-control) for groups and finer grants. To let people sign in with your identity provider instead of keys, see [Signing in](remote-server.md#signing-in).

## 4. Run it as a service

Write the server's settings:

```bash
sudo tee /var/lib/wvlet/.wvlet/server/server.jsonc > /dev/null <<'EOF'
{
  "profile": "default",
  "allowedHosts": ["wvlet.example.com"]
}
EOF
echo 'JAVA_OPTS=-XX:MaxRAMPercentage=70' | sudo tee /etc/wvlet/wvlet.env > /dev/null
```

`allowedHosts` has the name under which your users will reach the server, through the proxy of [step 5](#5-add-https). `JAVA_OPTS` lets the server use 70% of the host's memory. Without it, the server uses a quarter.

Let only the service read these files. It also needs to write `access.json`, because `grant` and `revoke` statements change it:

```bash
sudo chown -R wvlet:wvlet /var/lib/wvlet/.wvlet
sudo sh -c 'chmod 600 /var/lib/wvlet/.wvlet/profiles.json /var/lib/wvlet/.wvlet/server/*'
sudo chown root:wvlet /etc/wvlet/wvlet.env && sudo chmod 640 /etc/wvlet/wvlet.env
```

Add the service:

```ini title='/etc/systemd/system/wvlet-server.service'
[Unit]
Description=Wvlet server
Wants=network-online.target
After=network-online.target
# Without its settings, the server would be one that asks nobody for a key
AssertPathIsDirectory=/var/lib/wvlet/.wvlet/server

[Service]
User=wvlet
EnvironmentFile=/etc/wvlet/wvlet.env
StateDirectory=wvlet
StateDirectoryMode=0700
ExecStart=/opt/wvlet/bin/wvlet server start -w /var/lib/wvlet
# The JVM's exit code after SIGTERM
SuccessExitStatus=143
Restart=on-failure
RestartSec=5
PrivateTmp=yes
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

Start it, and check that it answers `ok`:

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now wvlet-server
curl --retry 30 --retry-delay 1 --retry-connrefused http://localhost:9090/ready
sudo journalctl -u wvlet-server | grep 'Web UI'
```

The second command must show port 9090. If another program holds that port, the server moves to the next free one, and the proxy of the next step would send your users' keys to that program. Then choose another one with `"port"` in `server.jsonc`, and use it in the proxy too.

If the server doesn't answer, `sudo journalctl -u wvlet-server` shows why.

## 5. Add HTTPS

The server speaks plain HTTP and, by default, only to its own host. Put a reverse proxy with a certificate in front of it, so that keys and results are encrypted on the network. With [Caddy](https://caddyserver.com/docs/install), which gets and renews the certificate for you, the whole configuration is:

```text title='/etc/caddy/Caddyfile'
wvlet.example.com {
  reverse_proxy 127.0.0.1:9090
}
```

```bash
sudo systemctl reload caddy
curl https://wvlet.example.com/ready
```

On a private network, where Caddy can't get a public certificate, add your own with a `tls <cert file> <key file>` line. Another proxy works too: forward every path to `127.0.0.1:9090`.

If you get `403 Host not allowed`, the server doesn't know the name in the URL. Add it to `allowedHosts` in `server.jsonc` and restart the server, or let the proxy send `127.0.0.1:9090` as the `Host` header.

:::danger
Never put a proxy in front of a server without users (`api-keys.json` or `oidcIssuer`). Such a server treats every request as the admin's, including all that come through the proxy.
:::

## 6. Connect

Open `https://wvlet.example.com` and sign in with a key to use the web UI.

For the CLI, each user adds the server to a profile on their own machine:

```json title='~/.wvlet/profiles.json'
{
  "profiles": [
    {
      "name": "company",
      "connectors": [
        {
          "name": "wvlet",
          "type": "wvlet",
          "host": "wvlet.example.com",
          "port": 443,
          "useHttps": true,
          "properties": { "token": "${WVLET_TOKEN}" }
        }
      ]
    }
  ]
}
```

```bash
export WVLET_TOKEN=<your key>
wvlet run -p company "show tables"
wvlet run -p company "from orders select count(*)"
```

Check it with a user's key as well as the admin's, since the admin passes every access check.

| What you see | What to do |
| --- | --- |
| `Missing or invalid bearer token` | Check `WVLET_TOKEN`, and that the key's hash is in `api-keys.json` |
| `TABLE_NOT_FOUND` for a user, but not for the admin | Grant the user `read` on the catalog, or on a schema or table in it with `usage` on what contains it |
| `PERMISSION_DENIED ... may not read local file` | Query the table by name; only admins read files by path |

## Keep it running

- **Change access** as an admin, without a restart. For example, this opens one table to a user who has no other access to `company`; `usage` makes the catalog and schema around it visible:

  ```bash
  wvlet run -p company "grant usage on catalog company to user 'bob'"
  wvlet run -p company "grant usage on schema company.main to user 'bob'"
  wvlet run -p company "grant read on table company.main.orders to user 'bob'"
  ```

- **Add or remove a key** in `/var/lib/wvlet/.wvlet/server/api-keys.json`, then run `sudo systemctl restart wvlet-server`. The server reads keys only when it starts, and queries that are running then fail.
- **Back up** `/etc/wvlet` and `/var/lib/wvlet`, which hold the settings, grants, deployed projects, and job history.
- **Monitor** `/ready`, which needs no key, and scrape [`/metrics`](remote-server.md#metrics-and-health-checks).
- **Limit load** with [query and memory limits](remote-server.md#query-queue-and-logs), and split it between teams with [queues](remote-server.md#queues).
- **Upgrade** while the service is stopped. Queries that are running then fail. Remove the old package first, or the files of both versions mix:

  ```bash
  sudo systemctl stop wvlet-server
  sudo rm -rf /opt/wvlet && sudo mkdir /opt/wvlet
  sudo tar -xzf wvlet-cli-<version>-linux-x64.tar.gz -C /opt/wvlet --strip-components 1 --no-same-owner
  sudo systemctl start wvlet-server
  ```

## Next

- [Remote Wvlet Server](remote-server.md): every server feature in detail
- [Running on a Cluster](../engines/wvlet-engine-cluster.md): add workers when one host isn't enough
- [Deploying a Cluster](../engines/wvlet-engine-cluster-deploy.md): the container image and Kubernetes
- [Deploy a project](../syntax/model-pipelines.md#deploy): run scheduled flows and models on the server
