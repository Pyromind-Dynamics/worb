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

