<p align="center">
  <img src="worb.svg" width="100" height="100" alt="worb logo">
</p>

# worb

https://worb.cloud

Local, single-binary server compatible with the standard `wandb` Python client. Also, a bad pun.

- **Powered by SQLite, Turso, or DuckDB**: single file, simple backups, built-in SQL console
- **Single executable**: build and run anywhere, just set `WANDB_BASE_URL=http://your-worb-server`
- **built-in GraphQL console**: for the men of culture

## Usage

```bash
# 本地单用户模式；没有 /etc/secrets/web_secret_key 时必须显式开启
WORB_ALLOW_LEGACY_AUTH=true ./worb
```

```python
import os
import wandb

os.environ["WANDB_DIR"] = "worb"
os.environ["WANDB_BASE_URL"] = "http://localhost:8080"
os.environ["WANDB_API_KEY"] = "dev-"+"lo"*20+"_example"

wandb.init(project="test-project", name="test-run")
for i in range(100):
    wandb.log({"loss": 1.0 / (i + 1), "step": i})
wandb.finish()
```

Then visit `http://localhost:8080` to see the run with metrics charts.

### Run link redirect

`GET /{entity}/{project}/runs/{runName}` redirects directly to the Console training board run page
`{ConsoleBaseURL}/training-board/runs/{run.ID}` without requiring a portal cookie (Console handles
login itself). The Console origin is resolved from `WORB_CONSOLE_BASE_URL` / `CONSOLE_WEB_BASE_URL`,
or from `APP_ENV` (`prod` → `https://console.pyromind.ai`, `pre` → `https://pre-console.pyromind.ai`,
`pre2` → `https://pre2-console.pyromind.ai`). When none is configured the route falls back to the
built-in worb `/runs/{run.ID}` page.

## Examples

Run the example scripts in the `examples/` directory to see how things work:

```bash
WANDB_BASE_URL=http://localhost:8080 uv run --no-project --with wandb python examples/complex.py
WANDB_BASE_URL=http://localhost:8080 uv run --no-project --with wandb python examples/histogram.py
WANDB_BASE_URL=http://localhost:8080 uv run --no-project --with wandb python examples/out_of_order.py
```

## Benchmark

Stress-test worb by simulating a 650B MoE LLM training run on 10,240 GPUs, logging ~120-8,300 metrics per step (per-layer norms, per-expert utilization, per-node GPU stats):

```bash
# quick test (50 steps, small cluster)
uv run --no-project --with wandb python examples/bench_llm.py --steps 50 --num-nodes 10

# full stress test (50k steps, 1280 nodes)
uv run --no-project --with wandb python examples/bench_llm.py
```

See `python examples/bench_llm.py --help` for all options.

## systemd

Build and install worb as a systemd service:

```bash
make install
```

This installs the binary to `/usr/local/bin`, sets up a systemd unit, and starts the service. Logs are available via `journalctl -u worb -f`.

A local single-user install has no portal JWT secret, so enable the explicit
legacy switch:

```bash
sudo mkdir -p /etc/systemd/system/worb.service.d
sudo tee /etc/systemd/system/worb.service.d/override.conf >/dev/null <<'EOF'
[Service]
Environment=WORB_ALLOW_LEGACY_AUTH=true
EOF
sudo systemctl daemon-reload
sudo systemctl restart worb
```

For production, do not enable that switch: place the portal `web_secret_key` in
`/etc/secrets/web_secret_key` (mode 0600), next to `db_passwd`.

To customize flags (host, port, data dir), edit `/etc/systemd/system/worb.service` and restart:

```bash
sudo systemctl daemon-reload
sudo systemctl restart worb
```

## Docker

Local single-user:

```bash
docker run -v ~/.worb:/data -p 8080:8080 \
  -e WORB_ALLOW_LEGACY_AUTH=true \
  ghcr.io/psarna/worb --data /data
```

Production must mount the portal secret at `/etc/secrets/web_secret_key`; see
“Portal JWT auth”.

## Build

```bash
make
# or just: go build .
```

## Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--host` | `127.0.0.1` | Host to bind to (use `0.0.0.0` for all interfaces) |
| `--port` | `8080` | Port to listen on |
| `--data` | `~/.worb` | Data directory for the database file and uploaded files |
| `--db-engine` | `sqlite` | Database engine: `sqlite`, `turso`, or `duckdb` |

## Kafka producer

Kafka is off by default. To enable the producer, set these environment variables
and restart worb.

```sh
export WORB_KAFKA_ENABLED=true
export APP_ENV=pre
export CLUSTER_REGION=cn-east-1
export KAFKA_BROKERS=kafka-1:9092,kafka-2:9092
```

Set the broker list for this deployment and match the environment and cluster
code of its Middleware instance. The producer resolves the topic at startup.

| APP_ENV | CLUSTER_REGION | Topic |
| --- | --- | --- |
| prod | cn-east-1 | `worb_events_topic_cn-east-1` |
| pre | cn-east-1 | `worb_events_topic_pre_cn-east-1` |
| pre2 | us-west-2 | `worb_events_topic_pre2_us-west-2` |

Other environments also include the environment suffix to isolate them from
production. Unset `WORB_KAFKA_TOPIC` for automatic routing. If present, it
must contain a complete, non-empty topic name and overrides automatic routing.
Existing deployments with a manual override keep sending to that topic.

Use a dedicated, pre-created topic and a trusted network with plaintext Kafka
listeners. Invalid settings stop startup when Kafka is enabled. A three-second
background probe checks broker connectivity only. An unavailable broker logs a
warning and does not block HTTP startup. The client reconnects on demand.

The producer reserves capacity before copying a message and releases it when
the delivery callback finishes. It allows up to 1,024 in-flight records and
16 MiB of keys and values across all Runs. A single Run can use up to 1,008
records and 15.5 MiB. If any limit would be exceeded, worb skips the message
and counts the drop immediately.
For each rejection reason, the producer logs the first drop and every 100th
drop. The reasons are `closing`, `global_record_limit`, `global_byte_limit`,
`run_record_limit` and `run_byte_limit`. The log includes the count for that
reason (`reason_count`) and the producer's total drops (`dropped`).
The client requests acknowledgments from all in-sync replicas.
Delivery logs include the message ID, topic, first 128 characters of the
key, duration and outcome (`sent`, `failed`, `unknown` or `dropped`). Kafka
receives the full key for partitioning. Acknowledgments
also include the partition and offset. A timeout can leave delivery uncertain.
On shutdown the producer stops accepting messages and waits up to five seconds
for submissions, client shutdown and delivery callbacks. The flush deadline
is four seconds from the start of producer shutdown. On timeout worb logs
pending record and byte counts. Late callbacks still release their capacity.
There is no disk replay.

With Kafka enabled, `file_stream` queues each non-empty file batch
after its WAL append succeeds. It does not wait for fsync, SQL ingestion or
Kafka delivery. Summary updates, artifact uploads and completion signals alone
do not publish events.

Each file batch produces at most one Kafka event. All three event types set
`data.schema_version` to `1` and use `{"encoding":"gzip+base64","payload":"..."}`
for `data.batch.records`, even for a single row. Base64-decode the payload,
decompress it with gzip, then parse the UTF-8 JSON array. The envelope and
`data.batch.record_count` remain readable without decompressing the records.
Use `event_type` to identify the file and the first decoded `line_num` to find
the starting line. Blank lines are skipped. Invalid metric records
(including arrays and `null`) count toward both `invalid_metrics` and `dropped`.

The serialized Kafka value, including the envelope, is limited to 512 KiB.
Only when the compressed batch exceeds this limit does worb replace large
log lines or individual metric values with `[Omit]`. It ranks values across
the batch by their original byte length, largest first. Ties follow input
row order, then metric key order. The size calculation includes the shared
truncation marker once per row. Several metrics can share this cost even
when replacing any one metric on its own would increase the row size.
The first eight candidates are tried individually. After that, worb doubles
the number of omitted fields at each check and narrows a fitting range
with up to ten more checks. Every candidate batch is checked against the
actual compressed size. Gzip sizes can fluctuate, so grouped checks can
omit extra fields or skip a fitting intermediate result. Console rows are
encoded directly into gzip without retaining the expanded JSON array.

Affected records carry `truncated: true` and `truncated_fields`, a list containing
`"line"` for logs or the exact keys inside `metrics` for metrics. A literal
`[Omit]` outside that list is user data. IDs, line numbers and steps are preserved.
If the event still exceeds the limit, worb counts one batch drop and sends
no partial event. The WAL and upload response are unchanged.

| File | Event type | Record fields |
| --- | --- | --- |
| `wandb-history.jsonl` | `worb_history_metrics` | `metrics`, `wandb_step`, `step`, `step_source` |
| `output.log` | `worb_console_log` | `line` |
| `wandb-events.jsonl` | `worb_system_metrics` | `metrics` |

Each cluster runs its own worb. Set `CLUSTER_REGION` to the same cluster code
as its Middleware deployment. Kafka requires a non-empty value on startup.
Every event carries top-level `cluster` from this setting and `env` from
`APP_ENV` (default `local`). The `X-Cluster` request header is ignored.

Each event has a unique `message_id`. The envelope `topic` matches the Kafka
topic. Use `data.run.run_id` as the Kafka partition key, including on retries.
The JSON payload omits `key`, `biz_code`, `batch.file_name` and
`batch.offset`. `timestamp` is the assembly time in Unix seconds as a string.
`received_at` is the UTC request
time in RFC 3339 format. Consumers must retain the worb-specific fields
`metadata` and `received_at` when decoding or retrying.
`data` includes `user_uid`, `auth_source`, `complete`, and only the ID and name
of each project and Run. The Run summary is excluded.

`WORB_KAFKA_CONFIG_FIELDS` selects the top-level Run settings included in
`data.config` for all three event types. By default, worb selects
`save_strategy,save_steps,eval_strategy,eval_steps,logging_steps,max_steps`.
Set a comma-separated list of exact field names and restart worb to replace
the defaults. Spaces around names, duplicates and empty entries are ignored.
An unset or empty list uses the defaults. Only supplied fields are sent.
If none are present when a Run starts sending batches, the hook waits up to
30 seconds for any selected field, then sends with `config: {}` on timeout.
An explicit `null` counts as present.

Consumers can deduplicate
retries by each decoded `record_id`, which includes the original line
number, content digest, environment, cluster and run context. Retries in the
same cluster keep the same ID. The same record in a different cluster gets a
different ID. A missing `train/global_step` gives a
null training step.

Top-level `metadata` defaults to `{}`. `X-Task-Id`, `X-Node-Code` and
`X-User-Id` are strings. Each is omitted if it exceeds 1 KiB.
Other eligible headers such as `X-Experiment-Id`
become snake_case fields such as `experiment_id` (8 KiB total business header
budget). Only values prefixed with `json:` are decoded as JSON. Malformed,
duplicate and known proxy, SDK or credential headers are skipped. Headers
are untrusted labels. Do not use them for authorization or put secrets in
custom headers, config, metrics or logs.

The hook allows 256 waiting batches and 16 MiB of estimated input across all
Runs, including metadata and the project and Run snapshots for each batch.
A single Run can use up to 240 waiting slots and 15.5 MiB. A worker frees
a slot when it takes a batch and releases the input budget when it finishes
processing the batch. Both the hook and the producer check global and per-Run
limits independently. Two Runs can fill all capacity in either order. A third
Run can use capacity as soon as it becomes available.
Four general workers and one worker reserved for inputs up to 64 KiB process
different Runs concurrently. Batches for the same Run are handed to the
producer in enqueue order.
Overload or delivery failures can lose events without changing the upload
response. With Kafka enabled, SIGTERM or SIGINT starts HTTP shutdown
with a ten-second deadline. A timeout is reported as an HTTP shutdown
failure. The hook then drains for up to five seconds before the Kafka
client flushes. Repeated SIGTERM or SIGINT signals do not interrupt
these steps. The hook counts discarded queued batches as drops and
cancels unfinished encoding on timeout.
Every 30 seconds the server checks for new failures, unknown outcomes,
drops, truncations or at least 80% buffer usage by count or bytes.
When configured, Kafka alerts
go directly to the Feishu webhook with cumulative counters and routing details.
`truncated_records` and `truncated_fields` count omissions in batches handed
to the producer, separately from drops and delivery acknowledgments.
The ten-minute per-process cooldown starts only after HTTP 200 with a
numeric JSON `code` of zero. If `code` is missing or null, worb checks the
legacy `StatusCode` field for the same value.
Truncation alerts and delivery alerts have independent cooldowns. Counter
increases during a cooldown are reported on the next check after expiry.
The monitor retries failures after one and then two seconds. A timeout may
lead to a duplicate notification. After three failed attempts, new failures
or a new backlog can trigger another alert. A continuously high backlog alone
does not restart exhausted retries.

## Portal JWT auth

The Portal Console proxy forwards the portal `auth_token` cookie to worb.
worb reads the portal `web_secret_key` from `/etc/secrets/web_secret_key`, the
same secret volume that supplies `db_host` / `db_passwd` / `db_name`. The file
must contain exactly the same single value the portal uses to sign
`auth_token`; commas are part of the secret and are not treated as rotation
separators. Restart both portal and worb after changing it.

A missing file leaves portal JWT verification disabled. Console read paths then
return `503` instead of silently falling back to an anonymous/local identity;
Bearer-key SDK paths keep working. An existing but empty file is a startup
error.

When the secret is present, worb verifies
the HS256 JWT, extracts `uid`, and scopes project/run queries to that entity.
The portal does not bind login tokens to an environment: prod/pre/pre2 share
the same `.pyromind.ai` `auth_token`, so one login works across them. worb
still supports an optional `WORB_TOKEN_ENVS` allow-list, but it only applies
to tokens that carry an `env` claim (legacy tokens minted before this change).
New portal tokens carry no `env` claim and are accepted by any worb, so do not
rely on `WORB_TOKEN_ENVS` for environment isolation.

| Environment Variable | Required | Description |
|----------------------|----------|-------------|
| `PORTAL_JWT_ISSUER` | No | Optional expected `iss` claim |
| `PORTAL_JWT_AUDIENCE` | No | Optional expected `aud` claim |
| `WORB_TOKEN_ENVS` | No | Optional allow-list for tokens that carry an `env` claim; unset disables the check, and tokens without the claim are always accepted |
| `WORB_ALLOW_LEGACY_AUTH` | No | `true` permits running with neither portal JWT nor gRPC lookup (local only) |

Without `/etc/secrets/web_secret_key`, worb still starts when
`USER_GRPC_ADDR` is configured (Bearer keys are validated by the user service).
Console read paths return `503` until the secret is mounted. If neither is
configured, startup fails unless `WORB_ALLOW_LEGACY_AUTH=true` is set for local
single-user development.

## SQL console

`/api/query` is disabled by default because it can read the whole database.
Enable it only for local single-user debugging with
`WORB_ENABLE_SQL_CONSOLE=true` (or by running with
`WORB_ALLOW_LEGACY_AUTH=true`). It is never available when portal JWT
authentication is enforced: in that mode any logged-in tenant could otherwise
read every tenant's rows. The portal proxy does not forward `/api/query`, and
the Console hides its SQL tab unless built with `VITE_WORB_SQL_CONSOLE=true`
while talking to worb directly.

In enforced mode:

- Console read paths (`/api/projects*`, `/api/runs*`, `/`, `/projects/*`,
  `/runs/*`) require a verified portal `auth_token` cookie. A Bearer key is
  rejected, so it cannot read projects.
- Training write paths (`/graphql`, `/files/*`, `/api/v1/*`) keep the previous
  Bearer behavior; Bearer keys are validated through the existing gRPC user
  lookup (`USER_GRPC_ADDR`). No extra configuration is required.

## Turso

To use [Turso](https://turso.tech) as a hosted database:

```bash
TURSO_URL=libsql://your-db.turso.io TURSO_AUTH_TOKEN=your-token ./worb --db-engine turso
```

| Environment Variable | Required | Description |
|---------------------|----------|-------------|
| `TURSO_URL` | Yes | Turso database URL (`libsql://...`) |
| `TURSO_AUTH_TOKEN` | No | Auth token (not needed for local dev) |

## Backup

All data lives in a single file (`~/.worb/worb.db`, `~/.worb/worb.duckdb`). To back it up, just copy the file — no export tools or dump commands needed.

## Demo

![](img/p1.webm)
![](img/p2.png)
![](img/p4.png)
![](img/p5.png)
![](img/p6.png)

