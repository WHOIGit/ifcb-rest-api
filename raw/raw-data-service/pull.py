"""Pulls bins the service doesn't have from an IFCB dashboard into S3.

A client with the ifcb:raw:pull scope (IFCB Annotate) names the dashboard a
bin comes from when it asks for the bin's ROI list. If the bin is in neither
S3 nor the raw data directory, its .hdr, .adc and .roi files are fetched from
that dashboard, checked, and uploaded to S3, where every later request finds
them. Nothing is ever deleted from S3.

Only dashboards on IFCB Annotate's list are pulled from (DashboardList). The
service loads the list when it starts; restarting it loads the list again.

ROI images are otherwise only made from the raw data directory. For a bin
pulled into S3, PngUploader uploads all of its images to S3 in the
background, without the image cache, which only gets images people view.
Images viewed before that are made one at a time by S3RoiImages.
"""
import asyncio
import contextlib
import hashlib
import logging
import secrets
import time
from array import array
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from urllib.parse import urlsplit

import botocore.exceptions
import httpx
from ifcbkit.adc import parse_adc_bytes
from ifcbkit.identifiers import add_target, parse_roi_id
from ifcbkit.stitching import bin_images, detect_pairs
from ifcbkit.stores.s3 import IfcbBinKeyTransformer
from PIL import Image

logger = logging.getLogger(__name__)

PULL_SCOPE = "ifcb:raw:pull"


class NotOnDashboard(Exception):
    """The dashboard doesn't have the bin."""


class DashboardNotListed(Exception):
    """The dashboard isn't on the list of dashboards to pull from."""


class DashboardListNotLoaded(Exception):
    """The list of dashboards to pull from hasn't loaded yet."""


class DashboardUnavailable(Exception):
    """The dashboard couldn't be reached, or sent something that isn't a bin."""


class Busy(Exception):
    """Too many pulls or drawings at once to wait for another."""


def check_dashboard_url(url: str) -> str:
    """Return the URL that raw files are fetched under, or raise ValueError.

    A bin's files are '<dashboard>/<bin>.<ext>', as IFCB dashboards serve them
    under a dataset's URL.
    """
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValueError("dashboard must be an http or https URL")
    if parts.username is not None or parts.password is not None:
        raise ValueError("dashboard URL must not contain a username or password")
    if parts.query or parts.fragment:
        raise ValueError("dashboard URL must not have a query or fragment")
    try:
        parts.port
    except ValueError:
        raise ValueError("dashboard URL has an invalid port")
    return url if url.endswith("/") else url + "/"


def stitched_rois(bin_id: str, adc: bytes, rois: dict) -> dict:
    """A bin's ROI list as its images are served: stitched, for old I-style bins.

    IFCB1-5 sometimes split a particle into two overlapping ROIs. Their images
    are served stitched together (ifcbkit's BinImages, as the IFCB dashboard
    does), so list each pair as its first ROI, covering both, and leave out
    the second, which has no image of its own.
    """
    adc_data = parse_adc_bytes(bin_id, adc, extended=True)
    pairs = [(a, b) for a, b in detect_pairs(bin_id, adc_data) if a in rois and b in rois]
    if not pairs:
        return rois
    rois = dict(rois)
    for a, b in pairs:
        ea, eb = adc_data[a], adc_data[b]
        x, y = min(ea["x"], eb["x"]), min(ea["y"], eb["y"])
        width = max(ea["x"] + ea["width"], eb["x"] + eb["width"]) - x
        height = max(ea["y"] + ea["height"], eb["y"] + eb["height"]) - y
        rois[a] = {**rois[a], "x": x, "y": y, "width": width, "height": height}
    for _, b in pairs:
        rois.pop(b, None)
    return rois


def check_raw_files(bin_id: str, hdr: bytes, adc: bytes, roi: bytes) -> None:
    """Raise DashboardUnavailable unless these look like one bin's raw files.

    Catches error pages served with a 200 and files cut short in transit:
    the .roi file must hold every ROI the .adc file lists.
    """
    try:
        hdr_text = hdr.decode("utf-8")
        adc_text = adc.decode("utf-8")
    except UnicodeDecodeError:
        raise DashboardUnavailable(f"{bin_id}: .hdr or .adc isn't text")
    # D-style headers are "key: value" lines. Old I-style ones (IFCB1-5) are
    # quoted text: "Imaging FlowCytobot Acquisition Software version 1.0; ..."
    old_style = bin_id.startswith("I")
    if not any(line.startswith('"') if old_style else ":" in line for line in hdr_text.splitlines()):
        raise DashboardUnavailable(f"{bin_id}: .hdr has no header fields")
    # the ROI's byte offset is the last column ifcbkit reads
    columns = 14 if bin_id.startswith("I") else 18
    for line in adc_text.splitlines():
        if line.strip() and len(line.split(",")) < columns:
            raise DashboardUnavailable(f"{bin_id}: .adc has lines with too few columns")
    end = 0
    for entry in parse_adc_bytes(bin_id, adc, extended=True).values():
        if "offset" not in entry:
            raise DashboardUnavailable(f"{bin_id}: .adc has a ROI without an offset")
        end = max(end, entry["offset"] + entry["width"] * entry["height"])
    if end > len(roi):
        raise DashboardUnavailable(f"{bin_id}: .roi is {len(roi)} bytes, .adc says at least {end}")


class DashboardList:
    """The dashboards bins may be pulled from, as IFCB Annotate lists them.

    Annotate serves its list at DASHBOARD_LIST_URL. It's loaded once, when the
    service starts, so the list only changes when an admin restarts the
    service. Annotate usually starts after this service, so loading is retried
    until it works; until then pulls are refused.
    """

    def __init__(self, url: str, token: str | None = None, *, http_client: httpx.AsyncClient | None = None,
                 retry_seconds: float = 30.0):
        self.url = url
        self.token = token
        self.client = http_client or httpx.AsyncClient(timeout=10.0, follow_redirects=False)
        self.retry_seconds = retry_seconds
        self.urls = None

    async def load(self) -> None:
        headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
        r = await self.client.get(self.url, headers=headers)
        r.raise_for_status()
        urls = set()
        for url in r.json()["dashboards"]:
            try:
                if not isinstance(url, str):
                    raise ValueError("not a URL")
                urls.add(check_dashboard_url(url))
            except ValueError as e:
                logger.warning("ignoring dashboard %r from %s: %s", url, self.url, e)
        self.urls = urls
        logger.info("loaded %d dashboards to pull from, from %s", len(urls), self.url)

    async def keep_loading(self) -> None:
        """Load the list, trying again every retry_seconds until it loads."""
        while self.urls is None:
            try:
                await self.load()
            except Exception as e:
                logger.warning("loading the dashboard list from %s failed (%r); trying again in %.0f s",
                               self.url, e, self.retry_seconds)
                await asyncio.sleep(self.retry_seconds)

    def check(self, dashboard: str) -> None:
        """Raise unless pulling from this dashboard (from check_dashboard_url) is allowed."""
        if self.urls is None:
            raise DashboardListNotLoaded()
        if dashboard not in self.urls:
            raise DashboardNotListed(dashboard)

    async def close(self):
        await self.client.aclose()


class _RedisLock:
    """One holder per key across every worker, through Redis.

    Without Redis, each worker process only keeps out its own requests.
    """

    def __init__(self, redis_client, prefix: str, hold_seconds: int):
        self.redis = redis_client
        self.prefix = prefix
        self.hold_seconds = hold_seconds
        self._local = {}

    @contextlib.asynccontextmanager
    async def hold(self, name: str, wait_seconds: float):
        """Yield True holding the lock, or False after another holder let go.

        Raises Busy if the other holder hasn't let go within wait_seconds.
        """
        if self.redis is None:
            lock = self._local.setdefault(name, asyncio.Lock())
            if lock.locked():
                async with lock:
                    pass
                yield False
                return
            async with lock:
                yield True
            return

        key = f"{self.prefix}:{name}"
        token = secrets.token_hex(8)
        if await self.redis.set(key, token, nx=True, ex=self.hold_seconds):
            try:
                yield True
            finally:
                # only release it if it's still ours
                if await self.redis.get(key) == token.encode():
                    await self.redis.delete(key)
            return
        deadline = time.monotonic() + wait_seconds
        while await self.redis.exists(key):
            if time.monotonic() > deadline:
                raise Busy(name)
            await asyncio.sleep(0.25)
        yield False


class _Slots:
    """At most `limit` of something at once across every worker, through Redis."""

    def __init__(self, redis_client, key: str, limit: int, ttl: int, poll_seconds: float = 0.25):
        self.redis = redis_client
        self.key = key
        self.limit = limit
        self.ttl = ttl
        self.poll_seconds = poll_seconds
        self._local = asyncio.Semaphore(limit)

    @contextlib.asynccontextmanager
    async def take(self, wait_seconds: float):
        if self.redis is None:
            async with self._local:
                yield
            return
        deadline = time.monotonic() + wait_seconds
        while True:
            count = await self.redis.incr(self.key)
            await self.redis.expire(self.key, self.ttl)
            if count <= self.limit:
                break
            await self.redis.decr(self.key)
            if time.monotonic() > deadline:
                raise Busy(self.key)
            await asyncio.sleep(self.poll_seconds)
        try:
            yield
        finally:
            await self.redis.decr(self.key)


class DashboardPuller:
    """Fetches a bin's raw files from a dashboard and uploads them to S3."""

    def __init__(
        self,
        s3_bin_store,
        dashboards: DashboardList,
        redis_client=None,
        *,
        http_client: httpx.AsyncClient | None = None,
        max_file_bytes: int = 256 * 1024 ** 2,
        concurrency: int = 4,
        timeout: float = 30.0,
        miss_seconds: int = 300,
        wait_seconds: float = 60.0,
    ):
        self.s3 = s3_bin_store
        self.dashboards = dashboards
        self.redis = redis_client
        self.client = http_client or httpx.AsyncClient(
            timeout=httpx.Timeout(timeout, connect=10.0),
            follow_redirects=False,
        )
        self.max_file_bytes = max_file_bytes
        self.miss_seconds = miss_seconds
        self.wait_seconds = wait_seconds
        self._locks = _RedisLock(redis_client, "ifcb_raw:pull", hold_seconds=int(timeout * 4 + 60))
        self._slots = _Slots(redis_client, "ifcb_raw:capacity:pull", concurrency, ttl=int(timeout * 4 + 60))

    async def close(self):
        await self.client.aclose()

    async def pull(self, bin_id: str, dashboard: str) -> None:
        """Make sure the bin's raw files are in S3, pulling them if not.

        :param dashboard: a URL from check_dashboard_url
        :raises DashboardListNotLoaded, DashboardNotListed, NotOnDashboard, DashboardUnavailable, Busy:
        """
        self.dashboards.check(dashboard)
        miss_key = f"ifcb_raw:pull_miss:{hashlib.sha256(dashboard.encode()).hexdigest()[:16]}:{bin_id}"
        if self.redis is not None and await self.redis.exists(miss_key):
            raise NotOnDashboard(bin_id)

        async with self._locks.hold(bin_id, self.wait_seconds) as holding:
            if not holding or await self.s3.exists(f"{bin_id}.adc"):
                # pulled by another request in the meantime
                return
            async with self._slots.take(self.wait_seconds):
                start = time.monotonic()
                try:
                    files = {ext: await self._fetch(f"{dashboard}{bin_id}.{ext}") for ext in ("hdr", "adc", "roi")}
                except NotOnDashboard:
                    if self.redis is not None:
                        await self.redis.set(miss_key, b"1", ex=self.miss_seconds)
                    raise
            await asyncio.to_thread(check_raw_files, bin_id, files["hdr"], files["adc"], files["roi"])
            # the .adc goes last: other requests take it to mean the bin is here
            for ext in ("roi", "hdr", "adc"):
                await self.s3.put(f"{bin_id}.{ext}", files[ext])
            logger.info("pulled %s from %s: %d bytes in %.1f s", bin_id, dashboard,
                        sum(map(len, files.values())), time.monotonic() - start)

    async def _fetch(self, url: str) -> bytes:
        try:
            async with self.client.stream("GET", url) as r:
                if r.status_code == 404:
                    raise NotOnDashboard(url)
                if r.status_code != 200:
                    raise DashboardUnavailable(f"{url}: HTTP {r.status_code}")
                chunks, size = [], 0
                async for chunk in r.aiter_bytes():
                    size += len(chunk)
                    if size > self.max_file_bytes:
                        raise DashboardUnavailable(f"{url}: larger than {self.max_file_bytes} bytes")
                    chunks.append(chunk)
                return b"".join(chunks)
        except httpx.HTTPError as e:
            raise DashboardUnavailable(f"{url}: {e!r}")


def png_bytes(image) -> bytes:
    buf = BytesIO()
    image.save(buf, format="PNG")
    return buf.getvalue()


class _RoiIndex:
    """Where each ROI's pixels are in a bin's .roi file, as compact arrays."""

    def __init__(self, bin_id: str, adc: bytes):
        entries = parse_adc_bytes(bin_id, adc, extended=True)
        n = max(entries, default=0) + 1
        self.offsets = array("Q", [0]) * n
        self.widths = array("I", [0]) * n
        self.heights = array("I", [0]) * n
        for target, entry in entries.items():
            if "offset" in entry:
                self.offsets[target] = entry["offset"]
                self.widths[target] = entry["width"]
                self.heights[target] = entry["height"]

    def find(self, target: int) -> tuple[int, int, int]:
        if not 0 < target < len(self.widths) or self.widths[target] == 0:
            raise KeyError(target)
        return self.offsets[target], self.widths[target], self.heights[target]


class S3RoiImages:
    """Makes single ROI images of bins whose raw files are in S3.

    Reads only the image's own bytes from the bin's .roi file, where the .adc
    says they are, as images are read from the raw data directory. Old
    I-style bins pair up images that have to be stitched together, so for
    those the whole .roi file is read.
    """

    def __init__(self, s3_client, bucket: str, raw_prefix: str = "", s3_bin_store=None, *, bins_indexed: int = 32):
        self.client = s3_client
        self.bucket = bucket
        self.prefix = raw_prefix.rstrip("/") if raw_prefix else ""
        self.bins = s3_bin_store
        self.bins_indexed = bins_indexed
        self._indexes = OrderedDict()
        self._loading = {}

    def _get(self, name: str, first: int | None = None, last: int | None = None) -> bytes:
        """A bin file from S3, or bytes first to last of it; KeyError if it isn't there."""
        # where AsyncS3BinStore keeps it
        key = IfcbBinKeyTransformer().transform_key(name)
        key = f"{self.prefix}/{key}" if self.prefix else key
        extra = {"Range": f"bytes={first}-{last}"} if first is not None else {}
        try:
            return self.client.get_object(Bucket=self.bucket, Key=key, **extra)["Body"].read()
        except botocore.exceptions.ClientError as e:
            if e.response.get("Error", {}).get("Code") in ("NoSuchKey", "404"):
                raise KeyError(name) from e
            raise

    async def _index(self, bin_id: str) -> _RoiIndex:
        index = self._indexes.get(bin_id)
        if index is None:
            # one load for every request that wants it at once
            lock = self._loading.setdefault(bin_id, asyncio.Lock())
            try:
                async with lock:
                    index = self._indexes.get(bin_id)
                    if index is None:
                        adc = await asyncio.to_thread(self._get, f"{bin_id}.adc")
                        index = await asyncio.to_thread(_RoiIndex, bin_id, adc)
                        self._indexes[bin_id] = index
                        while len(self._indexes) > self.bins_indexed:
                            self._indexes.popitem(last=False)
            finally:
                self._loading.pop(bin_id, None)
        else:
            self._indexes.move_to_end(bin_id)
        return index

    async def get(self, roi_id: str) -> bytes:
        """The ROI image as PNG; KeyError if its bin or the ROI isn't in S3."""
        bin_id, target = parse_roi_id(roi_id)
        if bin_id.startswith("I"):
            if self.bins is None or not await self.bins.exists(f"{bin_id}.roi"):
                raise KeyError(roi_id)
            images = await self.bins.read_images(bin_id, rois={target})
            if target not in images:
                raise KeyError(roi_id)
            return await asyncio.to_thread(png_bytes, images[target])
        offset, width, height = (await self._index(bin_id)).find(target)
        data = await asyncio.to_thread(self._get, f"{bin_id}.roi", offset, offset + width * height - 1)
        if len(data) != width * height:
            raise ValueError(f"{roi_id}: the .roi file ends before the image does")
        image = Image.frombuffer("L", (width, height), data, "raw", "L", 0, 1)
        return await asyncio.to_thread(png_bytes, image)


class PngUploader:
    """Uploads every ROI image of a pulled bin to S3, around the image cache.

    Runs in the background after a pull, one bin at a time across the
    service, making and uploading images a batch at a time. The image cache
    only gets the images people view; images viewed before this reaches them
    come from S3RoiImages.

    Uploads run on threads of their own: on the event loop's shared ones they
    would be capped at a few on a small machine, and the worker's other
    requests would wait behind them. Each upload also takes about 2-5 ms of
    the worker's CPU in boto3, so a bin of 8,000 images takes about 45 s
    however many run at once. s3_roi_store is a synchronous ROI store
    (ifcbkit's S3RoiStore).
    """

    def __init__(self, s3_bin_store, s3_roi_store, redis_client=None, *, batch: int = 500, concurrency: int = 16):
        self.s3 = s3_bin_store
        self.s3_rois = s3_roi_store
        self.batch = batch
        self._threads = ThreadPoolExecutor(concurrency, thread_name_prefix="png-upload")
        self._slots = _Slots(redis_client, "ifcb_raw:capacity:png_upload", 1, ttl=3600, poll_seconds=1.0)

    async def upload(self, bin_id: str) -> None:
        async with self._slots.take(wait_seconds=24 * 60 * 60):
            start = time.monotonic()
            adc = await self.s3.get(f"{bin_id}.adc")
            roi = await self.s3.get(f"{bin_id}.roi")
            images = await asyncio.to_thread(bin_images, bin_id, adc, roi)
            targets = list(images)
            loop = asyncio.get_running_loop()

            def make(batch):
                return {add_target(bin_id, t): png_bytes(images[t]) for t in batch}

            for i in range(0, len(targets), self.batch):
                pngs = await asyncio.to_thread(make, targets[i:i + self.batch])
                await asyncio.gather(*(loop.run_in_executor(self._threads, self.s3_rois.put, roi_id, png)
                                       for roi_id, png in pngs.items()))
            logger.info("uploaded %d ROI images of %s to S3 in %.1f s", len(targets), bin_id,
                        time.monotonic() - start)

    def close(self) -> None:
        self._threads.shutdown(wait=False, cancel_futures=True)
