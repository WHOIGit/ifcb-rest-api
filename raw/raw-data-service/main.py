"""FastAPI entrypoint for the IFCB raw data service."""
from contextlib import asynccontextmanager
import asyncio
from io import BytesIO
import json
import logging
import os
from typing import Annotated

import botocore
import boto3
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from ifcbkit import AsyncFilesystemBinStore, parse_hdr_bytes
from ifcbkit.stores.caching import CachingBinStore, CachingRoiStore
from ifcbkit.stores.filesystem import AsyncFilesystemRoiStore
from ifcbkit.stores.s3 import AsyncS3BinStore, AsyncS3RoiStore, S3RoiStore
from PIL import Image
import redis.asyncio as redis

from amplify_auth import AuthClient
from storage.s3 import BucketStore
from storage.redis import AsyncRedisStore

from .archives import build_bin_archive, build_roi_archive
from .models import RawBinParams, RawBinArchiveParams, BinIDParams, ROIImageParams, ROIArchiveParams
from .processor import capacity_limited, CAPACITY_FAST, CAPACITY_SLOW, render_bytes
from .pull import (
    PULL_SCOPE, Busy, DashboardList, DashboardListNotLoaded, DashboardNotListed, DashboardPuller,
    DashboardUnavailable, NotOnDashboard, PngUploader, S3RoiImages, check_dashboard_url, stitched_rois,
)
from .redis_client import get_redis_client, close_redis_client

logger = logging.getLogger(__name__)

# gunicorn and uvicorn only set up their own loggers, which left this
# service's INFO messages (pulls from dashboards, drawn bins) unshown
_service_logger = logging.getLogger(__name__.rsplit(".", 1)[0])
if not _service_logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("[%(asctime)s] [%(process)d] [%(levelname)s] %(name)s: %(message)s"))
    _service_logger.addHandler(_handler)
    _service_logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))
    _service_logger.propagate = False


class GlobalCapacityMiddleware:
    """ASGI middleware for global capacity limiting. Runs before auth."""

    def __init__(self, app):
        self.app = app
        self.redis_key = "ifcb_raw:capacity:global"

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        redis_client = await get_redis_client()
        if redis_client is None:
            await self.app(scope, receive, send)
            return

        state = self.app.state
        max_concurrent = getattr(state, 'global_capacity', 100)
        retry_after = getattr(state, 'capacity_retry_after', 1)
        key_ttl = getattr(state, 'capacity_key_ttl', 30)

        acquired = False
        response_started = False

        try:
            new_count = await redis_client.incr(self.redis_key)
            await redis_client.expire(self.redis_key, key_ttl)

            if new_count > max_concurrent:
                await redis_client.decr(self.redis_key)
                logger.warning(f"[GLOBAL CAPACITY] EXCEEDED: {new_count}/{max_concurrent} - returning 429")
                await self._send_429(send, retry_after)
                return

            acquired = True

            # Wrap send to track if response has started
            async def tracked_send(message):
                nonlocal response_started
                if message.get("type") == "http.response.start":
                    response_started = True
                await send(message)

            await self.app(scope, receive, tracked_send)

        except redis.RedisError as e:
            logger.error(f"[GLOBAL CAPACITY] Redis error: {e}")
            if not response_started:
                await self._send_503(send)
            return

        except Exception as e:
            # Catch-all for unexpected exceptions to prevent connection drops
            logger.exception(f"[GLOBAL CAPACITY] Unexpected error: {e}")
            if not response_started:
                await self._send_500(send, str(e))

        finally:
            if acquired and redis_client:
                try:
                    await redis_client.decr(self.redis_key)
                except redis.RedisError as e:
                    logger.error(f"[GLOBAL CAPACITY] Failed to decrement: {e}")

    async def _send_429(self, send, retry_after: int):
        await send({
            "type": "http.response.start",
            "status": 429,
            "headers": [
                (b"content-type", b"application/json"),
                (b"retry-after", str(retry_after).encode()),
            ],
        })
        await send({
            "type": "http.response.body",
            "body": b'{"error":"Server at capacity","detail":"global limit exceeded"}',
        })

    async def _send_503(self, send):
        await send({
            "type": "http.response.start",
            "status": 503,
            "headers": [
                (b"content-type", b"application/json"),
                (b"retry-after", b"5"),
            ],
        })
        await send({
            "type": "http.response.body",
            "body": b'{"error":"Service temporarily unavailable"}',
        })

    async def _send_500(self, send, detail: str = "Internal server error"):
        import json
        body = json.dumps({"error": "Internal server error", "detail": detail}).encode()
        await send({
            "type": "http.response.start",
            "status": 500,
            "headers": [
                (b"content-type", b"application/json"),
            ],
        })
        await send({
            "type": "http.response.body",
            "body": body,
        })


auth_service_url = os.getenv("AUTH_SERVICE_URL")
if not auth_service_url:
    raise ValueError("AUTH_SERVICE_URL environment variable is required")

auth_client = AuthClient(auth_service_url=auth_service_url)

@asynccontextmanager
async def lifespan(app: FastAPI):
    raw_data_dir = "/data/raw"  # Always mounted here in container
    # Redis client
    app.state.redis_client = await get_redis_client()

    # Capacity config (shared by GlobalCapacityMiddleware and capacity_limited dep)
    groups_json = os.getenv("CAPACITY_GROUPS")
    app.state.capacity_groups = json.loads(groups_json) if groups_json else {"fast": 40, "slow": 5}
    app.state.capacity_retry_after = int(os.getenv("CAPACITY_RETRY_AFTER", "1"))
    app.state.capacity_key_ttl = int(os.getenv("CAPACITY_KEY_TTL", "30"))
    app.state.global_capacity = int(os.getenv("GLOBAL_CAPACITY_LIMIT", "100"))
    retry_after_groups_json = os.getenv("CAPACITY_RETRY_AFTER_GROUPS")
    app.state.capacity_retry_after_groups = (
        {k: int(v) for k, v in json.loads(retry_after_groups_json).items()}
        if retry_after_groups_json else {}
    )

    s3_bucket = os.getenv("S3_BUCKET_NAME")
    s3_endpoint = os.getenv("S3_ENDPOINT_URL")
    s3_access_key = os.getenv("S3_ACCESS_KEY")
    s3_secret_key = os.getenv("S3_SECRET_KEY")
    s3_prefix = os.getenv("S3_PREFIX", "")
    s3_raw_prefix = os.getenv("S3_RAW_PREFIX", "")
    s3_concurrent_requests = int(os.getenv("S3_CONCURRENT_REQUESTS", "50"))

    s3_configured = all([s3_bucket, s3_access_key, s3_secret_key])
    fs_configured = os.path.exists(raw_data_dir)

    app.state.s3_roi_store = None
    app.state.fs_roi_store = None

    if s3_configured:
        app.state.s3_session = boto3.session.Session()
        app.state.s3_client = app.state.s3_session.client(
            's3',
            endpoint_url=s3_endpoint,
            aws_access_key_id=s3_access_key,
            aws_secret_access_key=s3_secret_key,
            config = botocore.config.Config(
                max_pool_connections=s3_concurrent_requests
            )
        )

        app.state.bucket_store = BucketStore(s3_bucket, app.state.s3_client)
        app.state.s3_roi_store = AsyncS3RoiStore(
            s3_bucket=s3_bucket,
            s3_client=app.state.s3_client,
            s3_prefix=s3_prefix,
        )

    if fs_configured:
        app.state.fs_roi_store = AsyncFilesystemRoiStore(raw_data_dir, file_type="png")

    fs_bin_store = AsyncFilesystemBinStore(raw_data_dir) if fs_configured else None
    s3_bin_store = AsyncS3BinStore(
        s3_bucket=s3_bucket,
        s3_client=app.state.s3_client,
        s3_prefix=s3_raw_prefix,
    ) if s3_configured else None
    if fs_bin_store and s3_bin_store:
        app.state.bin_store = CachingBinStore(fs=fs_bin_store, s3=s3_bin_store)
    elif fs_bin_store:
        app.state.bin_store = fs_bin_store
    elif s3_bin_store:
        app.state.bin_store = s3_bin_store
    else:
        app.state.bin_store = None

    redis_cache = AsyncRedisStore(app.state.redis_client) if app.state.redis_client else None
    app.state.roi_store = CachingRoiStore(
        cache=redis_cache,
        s3=app.state.s3_roi_store,
        fs=app.state.fs_roi_store,
    )

    # Bins pulled from dashboards are kept in S3, so pulling needs it, and the
    # list of dashboards to pull from (pull.py)
    app.state.dashboard_list = None
    app.state.dashboard_puller = None
    app.state.png_uploader = None
    app.state.s3_roi_images = None
    dashboard_list_url = os.getenv("DASHBOARD_LIST_URL")
    if s3_configured and dashboard_list_url:
        app.state.dashboard_list = DashboardList(dashboard_list_url, os.getenv("DASHBOARD_LIST_TOKEN"))
        app.state.dashboard_puller = DashboardPuller(
            s3_bin_store,
            app.state.dashboard_list,
            app.state.redis_client,
            max_file_bytes=int(os.getenv("DASHBOARD_MAX_FILE_MB", "256")) * 1024 ** 2,
            concurrency=int(os.getenv("DASHBOARD_PULL_CONCURRENCY", "4")),
        )
    if s3_configured:
        # Images of bins whose raw files are only in S3 (see pull.py)
        app.state.png_uploader = PngUploader(
            s3_bin_store,
            S3RoiStore(s3_bucket, app.state.s3_client, s3_prefix),
            app.state.redis_client,
            concurrency=int(os.getenv("PNG_UPLOAD_CONCURRENCY", "16")),
        )
        app.state.s3_roi_images = S3RoiImages(app.state.s3_client, s3_bucket, s3_raw_prefix, s3_bin_store)
    app.state.background_tasks = set()
    # in the background: the list's server may not be up yet
    loading = asyncio.create_task(app.state.dashboard_list.keep_loading()) if app.state.dashboard_list else None

    # init complete.
    yield
    # cleanup
    if loading is not None:
        loading.cancel()
        await app.state.dashboard_list.close()
    if app.state.dashboard_puller is not None:
        await app.state.dashboard_puller.close()
    if app.state.png_uploader is not None:
        app.state.png_uploader.close()
    await close_redis_client()


_inner_app = FastAPI(
    title="raw-data-server",
    description="IFCB raw data service.",
    lifespan=lifespan,
)

_auth = Depends(auth_client.require_scopes(["ifcb:raw:read"]))

_ROI_IMAGE_EXPIRES = 'Fri, 01 Jan 2038 00:00:00 GMT'
_RAW_FILE_MEDIA_TYPES = {"hdr": "text/plain", "adc": "text/csv", "roi": "application/octet-stream"}
_BIN_ARCHIVE_MEDIA_TYPES = {"zip": "application/zip", "tgz": "application/gzip"}
_ROI_IMAGE_MEDIA_TYPES = {"png": "image/png", "jpg": "image/jpeg"}
_ROI_ARCHIVE_MEDIA_TYPES = {"zip": "application/zip", "tar": "application/x-tar"}


async def _jpeg_from_png(png_bytes: bytes) -> bytes:
    buf = BytesIO()
    image = Image.open(BytesIO(png_bytes))
    await asyncio.to_thread(image.convert("RGB").save, buf, format="JPEG")
    buf.seek(0)
    return buf.getvalue()


@_inner_app.get("/health")
async def health():
    return {"status": "ok"}


@_inner_app.get("/data/raw/{bin_id}.{extension}", tags=["IFCB"], summary="Serve a raw IFCB file.")
async def raw_file(
    request: Request,
    path_params: Annotated[RawBinParams, Depends()],
    token_info=_auth,
    _cap=capacity_limited(CAPACITY_FAST),
):
    if request.app.state.bin_store is None:
        raise HTTPException(status_code=503, detail="Raw data store not configured.")
    try:
        content = await request.app.state.bin_store.get(f"{path_params.bin_id}.{path_params.extension}")
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Bin ID {path_params.bin_id} not found.")
    return render_bytes(content, _RAW_FILE_MEDIA_TYPES[path_params.extension])


@_inner_app.get("/data/archive/{bin_id}.{extension}", tags=["IFCB"], summary="Serve raw IFCB bin files in an archive.")
async def raw_archive_file(
    request: Request,
    path_params: Annotated[RawBinArchiveParams, Depends()],
    token_info=_auth,
    _cap=capacity_limited(CAPACITY_SLOW),
):
    if request.app.state.bin_store is None:
        raise HTTPException(status_code=503, detail="Raw data store not configured.")
    try:
        buf = await build_bin_archive(request.app.state.bin_store, path_params.bin_id, path_params.extension)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Bin ID {path_params.bin_id} not found.")
    return render_bytes(buf, _BIN_ARCHIVE_MEDIA_TYPES[path_params.extension])


def _in_background(request: Request, coroutine) -> None:
    """Run coroutine after the response, keeping a reference so it finishes."""
    tasks = request.app.state.background_tasks
    task = asyncio.create_task(coroutine)
    tasks.add(task)
    task.add_done_callback(tasks.discard)


async def _pull(request: Request, bin_id: str, dashboard: str) -> None:
    puller = request.app.state.dashboard_puller
    if puller is None:
        raise HTTPException(status_code=503, detail="Pulling from dashboards isn't configured "
                                                    "(it needs S3 and DASHBOARD_LIST_URL).")
    try:
        await puller.pull(bin_id, dashboard)
    except DashboardListNotLoaded:
        raise HTTPException(status_code=503, detail="The list of dashboards to pull from hasn't loaded yet.",
                            headers={"Retry-After": "30"})
    except DashboardNotListed:
        raise HTTPException(status_code=403, detail=f"{dashboard} isn't on the list of dashboards to pull from. "
                                                    "The list is loaded when the REST API starts; restart it "
                                                    "to load it again.")
    except NotOnDashboard:
        raise HTTPException(status_code=404, detail=f"Bin ID {bin_id} not found here or on the dashboard.")
    except DashboardUnavailable as e:
        logger.error("pulling %s failed: %s", bin_id, e)
        raise HTTPException(status_code=502, detail=f"Couldn't get bin ID {bin_id} from the dashboard: {e}")
    except Busy:
        raise HTTPException(status_code=503, detail="Too many bins being pulled; try again shortly.",
                            headers={"Retry-After": "5"})


async def _upload_after_pull(request: Request, bin_id: str) -> None:
    try:
        await request.app.state.png_uploader.upload(bin_id)
    except Exception:
        # its images are made when first viewed instead
        logger.exception("uploading ROI images of %s to S3 failed", bin_id)


async def _keep_in_s3(roi_store, roi_id: str, png: bytes) -> None:
    try:
        await roi_store.s3_store.put(roi_id, png)
    except Exception:
        logger.exception("keeping ROI image %s in S3 failed", roi_id)


@_inner_app.get("/data/rois/{bin_id}.json", tags=["IFCB"], summary="Serve list of ROI IDs associated with the bin.")
async def roi_ids(
    request: Request,
    path_params: Annotated[BinIDParams, Depends()],
    dashboard: Annotated[str | None, Query(
        max_length=2048,
        description="URL of an IFCB dashboard dataset to pull the bin from if it isn't here; "
                    f"its files are fetched as <dashboard>/<bin ID>.<ext>. Needs the {PULL_SCOPE} scope.",
    )] = None,
    token_info=_auth,
    _cap=capacity_limited(CAPACITY_FAST),
):
    store = request.app.state.bin_store
    if store is None:
        raise HTTPException(status_code=503, detail="Raw data store not configured.")
    bin_id = path_params.bin_id
    if dashboard is not None:
        if PULL_SCOPE not in token_info.scopes:
            raise HTTPException(status_code=403, detail=f"Pulling from a dashboard needs the {PULL_SCOPE} scope.")
        try:
            dashboard = check_dashboard_url(dashboard)
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e))
    # asked first: an S3-only store raises S3's own error for a missing file
    pulled = False
    if not await store.exists(f"{bin_id}.adc"):
        if dashboard is None:
            raise HTTPException(status_code=404, detail=f"Bin ID {bin_id} not found.")
        await _pull(request, bin_id, dashboard)
        pulled = True
    try:
        rois = await store.list_images(bin_id)
        if bin_id.startswith("I"):
            rois = await asyncio.to_thread(stitched_rois, bin_id, await store.get(f"{bin_id}.adc"), rois)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Bin ID {bin_id} not found.")
    if pulled:
        _in_background(request, _upload_after_pull(request, bin_id))
    return rois


@_inner_app.get("/metadata/raw/{bin_id}.json", tags=["IFCB"], summary="Serve metadata from the header file.")
async def metadata(
    request: Request,
    path_params: Annotated[BinIDParams, Depends()],
    token_info=_auth,
    _cap=capacity_limited(CAPACITY_FAST),
):
    if request.app.state.bin_store is None:
        raise HTTPException(status_code=503, detail="Raw data store not configured.")
    try:
        hdr_bytes = await request.app.state.bin_store.get(f"{path_params.bin_id}.hdr")
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Bin ID {path_params.bin_id} not found.")
    return await asyncio.to_thread(parse_hdr_bytes, hdr_bytes)


@_inner_app.get("/image/roi/{roi_id}.{extension}", tags=["IFCB"], summary="Serve a specified ROI.")
async def roi_image(
    request: Request,
    path_params: Annotated[ROIImageParams, Depends()],
    token_info=_auth,
    _cap=capacity_limited(CAPACITY_FAST),
):
    roi_store = request.app.state.roi_store
    try:
        try:
            png_bytes = await roi_store.get(path_params.roi_id)
        except KeyError:
            # The image store only makes images from the raw data directory.
            # For a bin whose raw files are only in S3 (pulled from a
            # dashboard), make this one from its slice of the .roi file there,
            # and keep it as the store does: in the cache, and in S3
            s3_images = request.app.state.s3_roi_images
            if s3_images is None:
                raise
            png_bytes = await s3_images.get(path_params.roi_id)
            await roi_store.cache_store.put(path_params.roi_id, png_bytes)
            if roi_store.s3_store is not None:
                _in_background(request, _keep_in_s3(roi_store, path_params.roi_id, png_bytes))
    except KeyError as e:
        raise HTTPException(status_code=404, detail=f"ROI ID {path_params.roi_id} not found.") from e
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error retrieving ROI ID {path_params.roi_id}: {e}")
    image_bytes = png_bytes if path_params.extension == "png" else await _jpeg_from_png(png_bytes)
    return render_bytes(image_bytes, _ROI_IMAGE_MEDIA_TYPES[path_params.extension],
                        headers={'Expires': _ROI_IMAGE_EXPIRES})


@_inner_app.get("/image/rois/{bin_id}.{extension}", tags=["IFCB"], summary="Serve ROI images in a tar/zip archive.")
async def roi_archive(
    request: Request,
    path_params: Annotated[ROIArchiveParams, Depends()],
    token_info=_auth,
    _cap=capacity_limited(CAPACITY_SLOW),
):
    store = request.app.state.bin_store
    if store is None:
        raise HTTPException(status_code=503, detail="Raw data store not configured.")
    try:
        buf = await build_roi_archive(store, path_params.bin_id, path_params.extension)
    except KeyError:
        raise HTTPException(status_code=404, detail=f"Bin ID {path_params.bin_id} not found.")
    return render_bytes(buf, _ROI_ARCHIVE_MEDIA_TYPES[path_params.extension])


# Global capacity ceiling - runs before auth, prevents connection errors.
# Config is read from _inner_app.state at request time (set in lifespan above).
app = GlobalCapacityMiddleware(_inner_app)
