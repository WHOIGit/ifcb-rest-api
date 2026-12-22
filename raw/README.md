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
| `GET /data/rois/{bin_id}.json[?dashboard=<url>]` | ROIs in the bin, keyed by ROI number, with `roi_id`, `x`, `y`, `width`, `height`. With `dashboard`, a bin that isn't here is pulled from that dashboard first (see [Pulling from dashboards](#pulling-from-dashboards)) | `fast` |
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
- **Bins only in S3:** an image not yet in the cache or S3 is made from the
  bin's raw files: on the filesystem if it's there, or else from just that
  image's bytes of the `.roi` file in S3. Either way it is then kept in the
  cache and S3.

### Pulling from dashboards

A client that knows which IFCB dashboard a bin comes from can have the service
fetch bins it doesn't have yet. IFCB Annotate does this with the dashboard
datasets it lists. `GET /data/rois/{bin_id}.json?dashboard=<dataset URL>`, for
a bin in neither S3 nor the filesystem:

1. fetches `<dataset URL>/<bin_id>.hdr`, `.adc` and `.roi` from the dashboard,
2. checks they are one bin's files (text `.hdr` and `.adc`, and a `.roi` holding
   every ROI the `.adc` lists),
3. uploads them to S3 under `S3_RAW_PREFIX`, and returns the ROI list,
4. then, in the background, uploads every ROI image of the bin to S3 under
   `S3_PREFIX`, one bin at a time across the service and
   `PNG_UPLOAD_CONCURRENCY` images at a time. These skip the image
   cache, which only gets images people view; an image viewed before its
   upload is made from its bytes of the `.roi` file in S3.

Nothing pulled is deleted. Pulling needs S3, and a token with the
`ifcb:raw:pull` scope as well as `ifcb:raw:read`, since it makes the service
fetch from a URL the client chose and store what it gets for everyone.

**Which dashboards:** only those on IFCB Annotate's list. Annotate serves its
dashboard datasets at `/dashboards.json`; set `DASHBOARD_LIST_URL` to that
(e.g. `http://annotate-web:8000/dashboards.json`) and `DASHBOARD_LIST_TOKEN` to
the token Annotate expects. The service loads the list **once, when it
starts**, and keeps trying every 30 seconds until Annotate answers; until then
pulls return 503. **To pick up dashboards added in Annotate since, restart the
service.** A dashboard not on the list returns 403. Without
`DASHBOARD_LIST_URL`, pulling is off (503).

The service also refuses dashboard URLs other than `http` or `https`, or with a
username, password, query or fragment (422), and doesn't follow redirects or
pull files over `DASHBOARD_MAX_FILE_MB` (502).

A bin the dashboard doesn't have returns 404, and the service doesn't ask that
dashboard about it again for 5 minutes. An unreachable dashboard, or files that
aren't a bin, return 502. Each bin is pulled by one request at a time, and at
most `DASHBOARD_PULL_CONCURRENCY` bins at once; a request that waits over a
minute for either returns 503 with `Retry-After`. Without `dashboard`, a
missing bin is a 404 as before.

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

Add `ifcb:raw:pull` to `--scopes` only for clients trusted to pull from
dashboards, such as IFCB Annotate.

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
| `DASHBOARD_LIST_URL` | none | IFCB Annotate's `/dashboards.json`: the dashboards bins may be pulled from. Without it, pulling is off |
| `DASHBOARD_LIST_TOKEN` | none | Sent as a bearer token when loading the list; Annotate's `DASHBOARD_LIST_TOKEN` |
| `DASHBOARD_MAX_FILE_MB` | `256` | Largest raw file pulled from a dashboard |
| `DASHBOARD_PULL_CONCURRENCY` | `4` | Bins pulled from dashboards at once, across all workers |
| `PNG_UPLOAD_CONCURRENCY` | `16` | ROI images of a pulled bin uploaded to S3 at once, on threads of their own. Each upload takes a few ms of the worker's CPU, so more doesn't make them much faster (about 45 s for a bin of 8,000 images); fewer leaves more CPU for the worker's other requests on a small machine. Keep it below `S3_CONCURRENT_REQUESTS` |
| `LOG_LEVEL` | `INFO` | The service's own log messages, such as pulls from dashboards; gunicorn logs separately |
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

**Tests** (no network or services needed):

```bash
cd raw
AUTH_SERVICE_URL=http://auth.invalid uv run python -m unittest discover -s tests -t .
```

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
