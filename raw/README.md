## Raw Data Service

REST API for serving IFCB raw data files and ROI images.

IFCB parsing, fileset discovery, and storage abstractions are provided by
[ifcbkit](https://github.com/WHOIGit/ifcbkit). This service keeps the HTTP API,
auth, capacity limiting, and archive assembly logic.

### Endpoints

All endpoints except `/health` require a bearer token with the `ifcb:raw:read`
scope (see [Authentication](#authentication)). Interactive API docs are at
`/docs`.

| Endpoint | Returns | Capacity group |
|----------|---------|----------------|
| `GET /health` | `{"status": "ok"}` (no auth) | none |
| `GET /data/raw/{bin_id}.{hdr,adc,roi}` | One raw bin file | `fast` |
| `GET /data/archive/{bin_id}.{zip,tgz}` | The bin's `.hdr`, `.adc` and `.roi` in one archive | `slow` |
| `GET /data/rois/{bin_id}.json` | ROIs in the bin, keyed by ROI number, with `roi_id`, `x`, `y`, `width`, `height` | `fast` |
| `GET /metadata/raw/{bin_id}.json` | Parsed header (`.hdr`) metadata | `fast` |
| `GET /image/roi/{roi_id}.{png,jpg}` | One ROI image, e.g. `D20170426T161648_IFCB009_00002.png` | `fast` |
| `GET /image/rois/{bin_id}.{zip,tar}` | All ROI images in the bin as PNGs | `slow` |

A malformed bin or ROI ID returns 422; a well-formed ID that doesn't exist
returns 404. Bin IDs are D-style (`D20170426T161648_IFCB009`) or I-style
(`IFCB1_2010_100_123456`); ROI IDs are a bin ID plus a five-digit ROI number
(`D20170426T161648_IFCB009_00002`). Data endpoints return 503 if no raw data
store is configured (see [Storage](#storage)).

### Storage

The service reads raw data from a local directory, from S3, or from both. Which
one it uses depends on what is configured; there is no backend switch.

- **Filesystem:** raw data is read from `/data/raw`. This path is fixed. In
  Docker, mount the host directory there with `HOST_IFCB_RAW_DATA_DIR`. If
  `/data/raw` does not exist, the filesystem store is disabled.
- **S3:** enabled when `S3_BUCKET_NAME`, `S3_ACCESS_KEY` and `S3_SECRET_KEY` are
  all set. Raw bin files are read under `S3_RAW_PREFIX`; ROI images under
  `S3_PREFIX`.
- **Both:** S3 acts as a cache in front of the filesystem. Raw files and ROI
  images not yet in S3 are read from the filesystem and then **written to S3**,
  so the S3 credentials need write access to the bucket. ROI image archives are
  read from the filesystem when the bin is there.
- **Redis:** when `REDIS_URL` is set, individual ROI images are also cached in
  Redis (bounded by `REDIS_MAX_MEMORY` with LRU eviction in the compose setup).
  Without Redis, that cache is an in-process dictionary per worker.

### Authentication

Tokens are validated against an [amplify-auth](https://github.com/WHOIGit/amplify-auth)
server at `AUTH_SERVICE_URL`. The service will not start without it. Requests
need `Authorization: Bearer <token>`; a missing or invalid token returns 401,
and a token without `ifcb:raw:read` returns 403.

`docker-compose.yml` runs an auth server (with its own Postgres) alongside the
service. Issue tokens with amplify-auth's `amplify-auth-cli`, using the same
`ADMIN_TOKEN`:

```bash
ADMIN_TOKEN=... AUTH_URL=http://localhost:8000 amplify-auth-cli create my-client --scopes ifcb:raw:read
```

### Environment Variables

Put these in `raw/.env`; `docker-compose.yml` reads it.

**Raw data service**

| Variable | Default | Notes |
|----------|---------|-------|
| `AUTH_SERVICE_URL` | none (**required**) | Set automatically by `docker-compose.yml` to the bundled auth server |
| `HOST_IFCB_RAW_DATA_DIR` | none | Host directory mounted read-only at `/data/raw` (required by `docker-compose.yml`) |
| `PORT` | `8001` | Host and container port |
| `S3_BUCKET_NAME` | none | Enables S3 together with the two keys below |
| `S3_ACCESS_KEY` | none | |
| `S3_SECRET_KEY` | none | |
| `S3_ENDPOINT_URL` | none | For non-AWS S3 such as VAST |
| `S3_PREFIX` | `""` | Key prefix for ROI images |
| `S3_RAW_PREFIX` | `""` | Key prefix for raw bin files |
| `S3_CONCURRENT_REQUESTS` | `50` | S3 connection pool size |
| `REDIS_URL` | none | Set automatically by `docker-compose.yml`. Without it, capacity limiting is off |
| `GUNICORN_WORKERS` | `50` (compose) / `8` (image) | |
| `GUNICORN_TIMEOUT` | `120` | Seconds |

**Bundled auth server, Postgres and Redis** (`docker-compose.yml` only)

| Variable | Default | Notes |
|----------|---------|-------|
| `ADMIN_TOKEN` | none | Admin credential for the auth server |
| `AUTH_PORT` | `8000` | |
| `TOKEN_CACHE_TTL` | `1800` | Seconds |
| `POSTGRES_DB` / `POSTGRES_USER` / `POSTGRES_PASSWORD` | `auth_db` / `auth_user` / `auth_password` | Change the password for any real deployment |
| `REDIS_MAX_MEMORY` | `512mb` | |

### Capacity Limiting

Concurrent requests are limited through Redis counters, so limits apply across
all gunicorn workers. A request over a limit gets 429 with a `Retry-After`
header; a Redis error gets 503.

- A **global** limit applies to every request, before authentication.
- Each endpoint also belongs to a **group** (see [Endpoints](#endpoints)): `fast`
  for single files and images, `slow` for archives. Endpoint-to-group
  assignment is fixed in code.

| Variable | Default | Notes |
|----------|---------|-------|
| `GLOBAL_CAPACITY_LIMIT` | `100` | Max concurrent requests overall |
| `CAPACITY_GROUPS` | `{"fast": 40, "slow": 5}` | JSON; max concurrent requests per group |
| `CAPACITY_RETRY_AFTER` | `1` | `Retry-After` seconds on 429 |
| `CAPACITY_RETRY_AFTER_GROUPS` | `{}` | JSON per-group overrides, e.g. `{"fast": 1, "slow": 30}` |
| `CAPACITY_KEY_TTL` | `30` | Redis key TTL in seconds, so counters recover after a crash |

### Running

**With Docker Compose** (service, auth server, Postgres, Redis):

```bash
cd raw
docker compose up -d
```

**Locally, for development** (Python and dependencies come from `uv.lock`):

```bash
cd raw
AUTH_SERVICE_URL=http://localhost:8000 uv run uvicorn raw-data-service.main:app --port 8001 --reload
```

Outside Docker the filesystem store still reads from `/data/raw`, so create or
symlink that path, or configure S3.

### Dependencies

Versions are pinned in `uv.lock`, and the Docker build installs exactly
those. After changing dependencies in `pyproject.toml`, or to pick up
newer versions, re-lock and commit `uv.lock`:

```bash
uv lock                            # after editing pyproject.toml
uv lock --upgrade-package pillow   # upgrade one package
uv lock --upgrade                  # upgrade everything
```

Dependabot opens weekly PRs for `uv.lock`, the Dockerfile base image, the
compose images, and GitHub Actions. CI only checks that the image builds; it
does not run the service.

### Docker Image

CI publishes the image to `ghcr.io/whoigit/ifcb-rest-api/raw-data-service`:

- `latest` - head of `main`
- `sha-<commit>` - every push to `main`
- `<version>` and `<major>.<minor>` - release tags like `v1.2.3`

Deployments should pin a `sha-` or version tag rather than `latest`.
