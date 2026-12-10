"""Pulls bins the service doesn't have from an IFCB dashboard into S3.

A client with the ifcb:raw:pull scope (IFCB Annotate) names the dashboard a
bin comes from when it asks for the bin's ROI list. If the bin is in neither
S3 nor the raw data directory, its .hdr, .adc and .roi files are fetched from
that dashboard, checked, and uploaded to S3, where every later request finds
them. Nothing is ever deleted from S3.

Only dashboards on IFCB Annotate's list are pulled from (DashboardList). The
service loads the list when it starts; restarting it loads the list again.

ROI images are otherwise only drawn from the raw data directory, so
ImageDrawer draws a bin whose raw files are only in S3: all of its images at
once, into the image cache and then S3.
"""
import asyncio
import contextlib
import hashlib
import logging
import secrets
import time
from io import BytesIO
from urllib.parse import urlsplit

import httpx
from ifcbkit.adc import parse_adc_bytes
from ifcbkit.identifiers import add_target
from ifcbkit.stitching import bin_images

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
    if not any(":" in line for line in hdr_text.splitlines()):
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

    def __init__(self, redis_client, key: str, limit: int, ttl: int):
        self.redis = redis_client
        self.key = key
        self.limit = limit
        self.ttl = ttl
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
            await asyncio.sleep(0.25)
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


def draw_pngs(bin_id: str, adc: bytes, roi: bytes) -> dict:
    """Every ROI image of a bin as PNG bytes, by ROI ID."""
    pngs = {}
    for target, image in bin_images(bin_id, adc, roi).items():
        buf = BytesIO()
        image.save(buf, format="PNG")
        pngs[add_target(bin_id, target)] = buf.getvalue()
    return pngs


class ImageDrawer:
    """Draws the ROI images of bins whose raw files are only in S3.

    A bin is drawn once, all at once: its .roi file can be tens of MB, too
    much to fetch for each image. The images go into the image cache, which
    serves them right away, and then to S3 for good.
    """

    def __init__(
        self,
        s3_bin_store,
        cache_store,
        s3_roi_store,
        redis_client=None,
        *,
        upload_concurrency: int = 16,
        wait_seconds: float = 30.0,
        drawn_seconds: int = 24 * 60 * 60,
    ):
        self.s3 = s3_bin_store
        self.cache = cache_store
        self.s3_rois = s3_roi_store
        self.redis = redis_client
        self.upload_concurrency = upload_concurrency
        self.wait_seconds = wait_seconds
        self.drawn_seconds = drawn_seconds
        self._locks = _RedisLock(redis_client, "ifcb_raw:draw", hold_seconds=300)
        self._drawn = {}
        self._uploads = set()

    async def draw(self, bin_id: str) -> bool:
        """Draw the bin's images unless they're drawn. False if it isn't in S3."""
        if await self._is_drawn(bin_id):
            return True
        if not await self.s3.exists(f"{bin_id}.roi"):
            return False
        async with self._locks.hold(bin_id, self.wait_seconds) as holding:
            if not holding or await self._is_drawn(bin_id):
                return True
            start = time.monotonic()
            adc = await self.s3.get(f"{bin_id}.adc")
            roi = await self.s3.get(f"{bin_id}.roi")
            pngs = await asyncio.to_thread(draw_pngs, bin_id, adc, roi)
            for roi_id, png in pngs.items():
                await self.cache.put(roi_id, png)
            # before letting go of the lock, or the next request draws it again
            await self._mark_drawn(bin_id)
            logger.info("drew %d ROI images of %s in %.1f s", len(pngs), bin_id, time.monotonic() - start)
        # Uploading takes longer than drawing; the cache serves them meanwhile
        task = asyncio.create_task(self._upload(bin_id, pngs))
        self._uploads.add(task)
        task.add_done_callback(self._uploads.discard)
        return True

    async def _upload(self, bin_id: str, pngs: dict) -> None:
        start = time.monotonic()
        limit = asyncio.Semaphore(self.upload_concurrency)

        async def upload(roi_id, png):
            async with limit:
                await self.s3_rois.put(roi_id, png)

        try:
            await asyncio.gather(*(upload(roi_id, png) for roi_id, png in pngs.items()))
        except Exception:
            # so it's drawn again once the cache lets go of its images
            await self._unmark_drawn(bin_id)
            logger.exception("uploading ROI images of %s to S3 failed", bin_id)
            return
        logger.info("uploaded %d ROI images of %s to S3 in %.1f s", len(pngs), bin_id, time.monotonic() - start)

    async def _is_drawn(self, bin_id: str) -> bool:
        if self.redis is not None:
            return bool(await self.redis.exists(f"ifcb_raw:drawn:{bin_id}"))
        return self._drawn.get(bin_id, 0) > time.monotonic()

    async def _mark_drawn(self, bin_id: str) -> None:
        if self.redis is not None:
            await self.redis.set(f"ifcb_raw:drawn:{bin_id}", b"1", ex=self.drawn_seconds)
        else:
            self._drawn[bin_id] = time.monotonic() + self.drawn_seconds

    async def _unmark_drawn(self, bin_id: str) -> None:
        if self.redis is not None:
            await self.redis.delete(f"ifcb_raw:drawn:{bin_id}")
        else:
            self._drawn.pop(bin_id, None)
