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
./worb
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

For production, do not enable that switch: configure `PORTAL_JWT_SECRET` or
`PORTAL_JWT_SECRET_FILE` instead.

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

Production must provide the portal JWT secret instead; see “Portal JWT auth”.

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
When `PORTAL_JWT_SECRET` (or `PORTAL_JWT_SECRET_FILE`) is set, worb verifies
the HS256 JWT, extracts `uid`, and scopes project/run queries to that entity.

| Environment Variable | Required | Description |
|----------------------|----------|-------------|
| `PORTAL_JWT_SECRET` | No | Portal `web_secret_key`; enables enforcement |
| `PORTAL_JWT_SECRET_FILE` | No | File containing the same secret (Kubernetes secret mount) |
| `PORTAL_JWT_ISSUER` | No | Optional expected `iss` claim |
| `PORTAL_JWT_AUDIENCE` | No | Optional expected `aud` claim |
| `WORB_ALLOW_LEGACY_AUTH` | No | `true` permits running without a JWT secret (local single-user only) |
| `WORB_STRICT_WRITE_AUTH` | No | `true` requires gateway-validated Bearer on training/write paths |
| `WORB_TRUST_BEARER` | No | `true` trusts client Bearer keys (gateway/network must validate them) |
| `WORB_GATEWAY_SECRET` | No | Trust Bearer keys only when `X-Worb-Gateway-Token` matches this value |

Without `PORTAL_JWT_SECRET` / `PORTAL_JWT_SECRET_FILE`, worb now **fails to
start** unless `WORB_ALLOW_LEGACY_AUTH=true` is explicitly set for local
single-user development. A missing secret no longer silently disables auth.

In enforced mode:

- Console read paths (`/api/projects*`, `/api/runs*`, `/`, `/projects/*`,
  `/runs/*`) require a verified portal `auth_token` cookie. A Bearer key is
  rejected, so it cannot read projects.
- Training write paths (`/graphql`, `/files/*`, `/api/v1/*`) keep the previous
  Bearer behavior by default, so wandb training continues to work without
  extra configuration.
- Set `WORB_STRICT_WRITE_AUTH=true` if you also want write paths to require a
  gateway-validated Bearer. In that mode use `WORB_GATEWAY_SECRET`
  (recommended) or `WORB_TRUST_BEARER=true` only after locking direct worb
  access down to the trusted gateway.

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

