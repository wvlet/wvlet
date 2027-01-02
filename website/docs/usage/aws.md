---
sidebar_label: Run Wvlet on AWS
description: "Run a private wvlet server in your own AWS account from a CloudFormation template: HTTPS, sign-in with your identity provider, tables on S3, and workers that start when queries need them."
---

# Run Wvlet on AWS

Two CloudFormation templates set up a private wvlet server for your organization, in your own AWS account. People sign in with your identity provider, and read only what you grant them. Tables and all state are in S3, so you can replace the server at any time. This page starts at an empty account and ends with a second user's first query.

The template creates:

- A server on ECS Fargate, behind an internal load balancer with HTTPS. Nothing has a public IP address, except the NAT gateway of the network template.
- Workers on Fargate that start when large queries need them. None runs, or costs anything, while nobody needs one.
- Two private S3 buckets, one for data and one for the server's state.
- IAM roles for the server and the workers that reach only these buckets, and a token between both that AWS generates.

You need:

- The [AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html), signed in as someone who may create networks, IAM roles, and ECS services
- A domain where you can add names, such as `example.com`
- An identity provider that supports OpenID Connect, such as Okta, Microsoft Entra ID, Auth0, or Keycloak
- A way into the network for your users, such as a VPN or a connection from your office
- A [release of Wvlet](https://github.com/wvlet/wvlet/releases), 2027.1.0 or later

*Not released yet: newer than 2027.1.0 (the names of the server commands; see [`wvlet server`](cli-reference.md#wvlet-server) for those of 2027.1.0).*

## 1. Prepare the account

Choose a region, and download the [templates](https://github.com/wvlet/wvlet/tree/main/packaging/aws) of the [release](https://github.com/wvlet/wvlet/releases) that you will run:

```bash
export AWS_REGION=us-east-1
base=https://raw.githubusercontent.com/wvlet/wvlet/v<version>/packaging/aws
curl -fsSLO $base/network.yaml -fsSLO $base/wvlet.yaml
```

The first ECS cluster of an account needs a role that AWS defines. Create it once. The command fails if the account has it, which is fine:

```bash
aws iam create-service-linked-role --aws-service-name ecs.amazonaws.com
```

If you have a VPC with two private subnets in different zones that reach the internet through a NAT gateway, use it and go on with step 2. Otherwise, create one:

```bash
aws cloudformation deploy --stack-name wvlet-network --template-file network.yaml
aws cloudformation describe-stacks --stack-name wvlet-network \
  --query 'Stacks[0].Outputs' --output table
```

The table has the `VpcId` and `SubnetIds` for step 4. The network's addresses are `10.60.0.0/16`. If your VPN or office uses them already, add `--parameter-overrides Cidr=<another /16>`.

## 2. Get a certificate

Request a certificate for the server's name in the same region, and see the DNS record that it asks for. The record can take a few seconds to appear, so repeat the second command if it prints `null`:

```bash
CERT=$(aws acm request-certificate --domain-name wvlet.example.com \
  --validation-method DNS --query CertificateArn --output text)
aws acm describe-certificate --certificate-arn $CERT \
  --query 'Certificate.DomainValidationOptions[0].ResourceRecord'
```

Add the record to your domain, and wait until AWS has found it:

```bash
aws acm wait certificate-validated --certificate-arn $CERT
```

## 3. Register Wvlet with your identity provider

Create a public client, which has no secret, with:

- The redirect URI `https://wvlet.example.com/`, for signing in to the web UI
- The device authorization grant, for `wvlet server login`
- The scopes `openid`, `profile`, `email`, and `offline_access`, and a `groups` claim if you want to grant to groups

Note its client id and the provider's issuer URL. If the provider wants two clients for the web and for the command line, pass the second one as `OidcCliClientId` in the next step.

## 4. Create the server

```bash
aws cloudformation deploy --stack-name wvlet --template-file wvlet.yaml \
  --capabilities CAPABILITY_IAM --parameter-overrides \
  VpcId=vpc-0123456789abcdef0 \
  SubnetIds=subnet-0123456789abcdef0,subnet-0fedcba9876543210 \
  ClientCidr=10.0.0.0/8 \
  DomainName=wvlet.example.com \
  CertificateArn=$CERT \
  OidcIssuer=https://idp.example.com \
  OidcClientId=wvlet \
  AdminUser=admin@example.com \
  Image=ghcr.io/wvlet/wvlet:<version>
```

- `ClientCidr` is the range of addresses that may connect, such as your VPN's.
- `AdminUser` is the email address of the first admin, as the identity provider has it.
- `HostedZoneId` adds the server's name to a Route 53 zone. Without it, point `wvlet.example.com` to the output `LoadBalancerName` with a CNAME record.

The command returns when the server is ready. See its outputs, which have the names of the buckets, with `aws cloudformation describe-stacks --stack-name wvlet --query 'Stacks[0].Outputs' --output table`.

If it fails, the stack's events have the reason. If they say that the service couldn't start, read the server's log, which stays when the stack is rolled back:

```bash
aws logs describe-log-groups --log-group-name-prefix wvlet-LogGroup --query 'logGroups[].logGroupName'
aws logs tail <name> --since 1h
```

Before you try again, delete the failed stack with `aws cloudformation delete-stack --stack-name wvlet`. Each attempt leaves two buckets behind, which you can delete.

## 5. Sign in and load a table

From a computer that reaches the network, sign in as the admin:

```bash
wvlet server login --server https://wvlet.example.com
wvlet server whoami --server https://wvlet.example.com
```

Copy a file to the folder `files/` of the data bucket, and save it as a table:

```bash
aws s3 cp orders.parquet s3://<DataBucketName>/files/orders.parquet

wvlet run -t wvlet --host wvlet.example.com \
  "from 's3://<DataBucketName>/files/orders.parquet' save to orders"
```

## 6. Let a second user query it

Whoever can sign in may run queries and see the names of tables, but reads nothing yet. Grant the table to a colleague, or to a group:

```bash
wvlet run -t wvlet --host wvlet.example.com \
  "grant read on table wvlet.main.orders to user 'alice@example.com'"
```

Alice signs in on her own computer, and runs her first query:

```bash
wvlet server login --server https://wvlet.example.com
wvlet run -t wvlet --host wvlet.example.com "from orders limit 10"
```

She can also open `https://wvlet.example.com/`. The file that the table came from stays closed to her, until you `grant read on location files`.

To give teams folders and databases of their own, go on with [Run Wvlet for a Team](team-server.md). The template puts everyone in the org `main`, so use groups for the teams.

**Don't grant the location `tables`.** It holds the files of all tables, so whoever reads it reads every table.

## Change the setup

- **Upgrade or change a setting** with the same command as in step 4. Values that you leave out stay as they are. The server stops meanwhile, and running queries fail. Its state and tables stay.
- **Large queries**: `WorkerCpus` and `MaxWorkers` set how much a query can use. `WorkerCapacity=FARGATE_SPOT` is cheaper, and AWS may stop such workers at any time, so that some queries start over.
- **Your own buckets**: the server's settings are in `wvlet.yaml`. Add a [storage location with a role](remote-server.md#storage-locations) to `LOCATIONS` there, let that role trust the output `ServerRoleArn`, and pass the role in `LocationRoleArns`.
- **Without the internet**: copy the image to Amazon ECR, and use subnets with VPC endpoints for S3, ECR, CloudWatch Logs, Secrets Manager, ECS, and STS. The server also has to reach your identity provider.

## Who waits for whom {#queues}

Each org has a [queue](remote-server.md#queues) of its own, and so do the [flow runs](../syntax/flow.md) of each org. One org can't take all slots, so its long queries don't keep another org waiting. When several orgs fill the server, they share the slots. Within an org, users take turns: a colleague's first query goes before the rest of your batch.

The template puts everyone in the org `main`. Until you [take the org from your identity provider](team-server.md), the columns for one org are the limits of the whole server, and only the turns between users apply, also between teams.

This many run at the same time:

| `ServerCpus` | Queries of one org | Queries of all orgs | Flow runs of one org | Flow runs of all orgs |
| --- | --- | --- | --- | --- |
| 2 | 2 | 3 | 4 | 6 |
| 4 (default) | 2 | 3 | 6 | 8 |
| 8 | 4 | 6 | 8 | 12 |
| 16 | 8 | 12 | 16 | 24 |

- **More can wait**: up to 400 queries and 60 flow runs of an org. Past that, a query fails with `RESOURCE_EXHAUSTED`, and a scheduled run is skipped.
- A flow run keeps its slot while it waits for data.
- Users without an org, and their flow runs, share the queue `default`, which runs as many as one org.
- The memory of the server isn't split between orgs. While it is full, queries of all orgs wait.

An admin can see the queues, and change a limit while the server runs:

```bash
wvlet server queue list --server https://wvlet.example.com
wvlet server queue set 'flows/${org}' --max-running 3 --server https://wvlet.example.com
```

Let an org run at least 2 queries: with 1, its users don't take turns, and the oldest query goes first.

The change is kept when the server is replaced, but not when you deploy a template with another limit for that queue, which another `ServerCpus` can also bring. To keep your limits in the template, edit `QUEUES` in `wvlet.yaml`, and deploy it again. `maxRunningQueries` in `SERVER` is the limit of all queues together, so raise it with them.

## What stays private

- The template and its parameters hold no secret. AWS generates the token between the server and its workers, and stores it in Secrets Manager.
- No query can read the state bucket. Give access to it only to people who may see everyone's statements. It keeps deleted versions for 30 days.
- Anyone in the AWS account who may change the ECS service, or read the buckets, gets around Wvlet's grants. Use an account of its own if that matters.
- To see who queried what, read the [audit log](remote-server.md#audit-log).

## What it costs

While nobody uses it, you pay for the server's container, the load balancer, the NAT gateway, and storage. Workers cost only while they run. The [AWS Pricing Calculator](https://calculator.aws/) has the prices of your region. `ServerCpus=2` is the smallest server.

## Remove it

Deleting the stacks keeps the two buckets, and with them all tables and state, and the server's log. If the first deletion fails because workers are still running, repeat it after five minutes, when they have stopped:

```bash
aws cloudformation delete-stack --stack-name wvlet
aws cloudformation wait stack-delete-complete --stack-name wvlet
aws cloudformation delete-stack --stack-name wvlet-network
```

Delete the buckets yourself once you no longer need what is in them. A new stack makes new buckets.
