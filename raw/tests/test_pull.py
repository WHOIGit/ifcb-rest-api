"""Tests for pulling bins from dashboards (raw-data-service/pull.py).

Run from raw/: python -m unittest discover -s tests -t .
"""
import asyncio
import importlib
import os
import threading
import time
import unittest
from io import BytesIO

import httpx
from amplify_auth.client import TokenInfo
from botocore.exceptions import ClientError
from ifcbkit.stitching import bin_images
from ifcbkit.stores import AsyncBinStore, AsyncRoiStore
from ifcbkit.stores.caching import CachingRoiStore
from ifcbkit.stores.s3 import AsyncS3BinStore, AsyncS3RoiStore, S3RoiStore
from PIL import Image

os.environ.setdefault("AUTH_SERVICE_URL", "http://auth.invalid")
pull = importlib.import_module("raw-data-service.pull")
main = importlib.import_module("raw-data-service.main")

BIN = "D20240101T000000_IFCB001"
DASHBOARD = "https://dashboard.example.org/dataset/"
SIZES = ((4, 3), (2, 5), (6, 1))


def make_bin(sizes=SIZES):
    """A D-style bin's raw files: one .adc line per ROI of these sizes."""
    lines, roi, offset = [], b"", 0
    for i, (width, height) in enumerate(sizes):
        fields = ["0"] * 24
        fields[0] = str(i + 1)
        fields[15], fields[16], fields[17] = str(width), str(height), str(offset)
        lines.append(",".join(fields))
        roi += bytes([10 * (i + 1)]) * (width * height)
        offset += width * height
    return {"hdr": b"softwareVersion: test\r\nrunTime: 1200\r\n", "adc": "\r\n".join(lines).encode(), "roi": roi}


OLD_BIN = "IFCB1_2010_100_123456"
# how IFCB1-5 headers start: quoted text, no "key: value" lines
OLD_HDR = (b'"Imaging FlowCytobot Acquisition Software version 1.0; October 2005"\r\n'
           b'"Heidi M. Sosik and Robert J. Olson"\r\n'
           b'"Woods Hole Oceanographic Institution"\r\n'
           b'"SyringeStatus =  0"\r\n'
           b'"Temp Humidity BinarizeThresh PMT1hv(ssc) PMT2hv(chl) BlobSizeThresh"\r\n'
           b'" 2.36"," 52.41"," 40"," .5"," .55"," 10"\r\n')


def make_old_bin(sizes=SIZES, boxes=None):
    """An old I-style bin's raw files: 16-column .adc lines, a V1 header.

    boxes, if given, are (trigger, x, y, width, height) per ROI instead of sizes.
    """
    boxes = boxes or [(i + 1, 0, 0, width, height) for i, (width, height) in enumerate(sizes)]
    lines, roi, offset = [], b"", 0
    for i, (trigger, x, y, width, height) in enumerate(boxes):
        fields = ["0"] * 16
        fields[0], fields[9], fields[10] = str(trigger), str(x), str(y)
        fields[11], fields[12], fields[13] = str(width), str(height), str(offset)
        lines.append(",".join(fields))
        roi += bytes([10 * (i + 1)]) * (width * height)
        offset += width * height
    return {"hdr": OLD_HDR, "adc": "\r\n".join(lines).encode(), "roi": roi}


class FakeBinStore(AsyncBinStore):
    def __init__(self, files=None):
        self.files = dict(files or {})
        self.puts = []
        self.gets = []

    async def exists(self, key):
        return key in self.files

    async def get(self, key):
        self.gets.append(key)
        if key not in self.files:
            raise KeyError(key)
        return self.files[key]

    async def put(self, key, data):
        self.puts.append(key)
        self.files[key] = data


class FakeRoiStore(AsyncRoiStore):
    def __init__(self):
        self.images = {}

    async def exists(self, roi_id):
        return roi_id in self.images

    async def get(self, roi_id):
        if roi_id not in self.images:
            raise KeyError(roi_id)
        return self.images[roi_id]

    async def put(self, roi_id, image_data):
        self.images[roi_id] = image_data


class FakeS3Client:
    """The boto3 calls S3 stores make, in memory: keys are as in a real bucket."""

    def __init__(self):
        self.objects = {}
        self.gets = []

    def put_object(self, Bucket, Key, Body):
        self.objects[Key] = Body

    def head_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {}

    def get_object(self, Bucket, Key, Range=None):
        self.gets.append((Key, Range))
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        data = self.objects[Key]
        if Range:
            first, last = map(int, Range.removeprefix("bytes=").split("-"))
            data = data[first:last + 1]
        return {"Body": BytesIO(data)}


def s3_stores(client):
    """Raw files under raw/, ROI images under rois/, as S3_RAW_PREFIX and S3_PREFIX set them."""
    return AsyncS3BinStore("ifcb", client, "raw"), AsyncS3RoiStore("ifcb", client, "rois")


def expected_png(roi_id, files=None):
    files = files or make_bin()
    bin_id, target = roi_id.rsplit("_", 1)
    return pull.png_bytes(bin_images(bin_id, files["adc"], files["roi"])[int(target)])


class FakeRedis:
    """The few Redis commands pull.py uses, without expiry."""

    def __init__(self):
        self.data = {}

    async def set(self, key, value, nx=False, ex=None):
        if nx and key in self.data:
            return None
        self.data[key] = value if isinstance(value, bytes) else str(value).encode()
        return True

    async def get(self, key):
        return self.data.get(key)

    async def exists(self, key):
        return int(key in self.data)

    async def delete(self, key):
        self.data.pop(key, None)

    async def incr(self, key):
        self.data[key] = str(int(self.data.get(key, b"0")) + 1).encode()
        return int(self.data[key])

    async def decr(self, key):
        self.data[key] = str(int(self.data.get(key, b"0")) - 1).encode()
        return int(self.data[key])

    async def expire(self, key, seconds):
        return True


class Dashboard:
    """A dashboard serving files by URL; anything else is a 404 page."""

    def __init__(self, files=None, delay=0.0):
        self.files = {DASHBOARD + f"{BIN}.{ext}": (200, data) for ext, data in make_bin().items()}
        self.files.update(files or {})
        self.delay = delay
        self.requests = []

    async def handle(self, request):
        self.requests.append(str(request.url))
        if self.delay:
            await asyncio.sleep(self.delay)
        status, body = self.files.get(str(request.url), (404, b"<html>Not found</html>"))
        if status in (301, 302):
            return httpx.Response(status, headers={"location": body.decode()})
        return httpx.Response(status, content=body)


def make_list(urls=(DASHBOARD,)):
    """A dashboard list as if loaded from Annotate."""
    dashboards = pull.DashboardList("http://annotate.invalid/dashboards.json")
    dashboards.urls = set(urls)
    return dashboards


def make_puller(dashboard, s3, redis=None, dashboards=None, **kwargs):
    client = httpx.AsyncClient(transport=httpx.MockTransport(dashboard.handle))
    return pull.DashboardPuller(s3, dashboards or make_list(), redis, http_client=client, **kwargs)


class DashboardUrlTests(unittest.TestCase):

    def test_files_are_fetched_under_the_url(self):
        self.assertEqual(pull.check_dashboard_url("https://ifcb-data.whoi.edu/mvco"), "https://ifcb-data.whoi.edu/mvco/")
        self.assertEqual(pull.check_dashboard_url("http://example.org:8000/a/"), "http://example.org:8000/a/")

    def test_only_plain_http_urls_are_accepted(self):
        for bad in ("ftp://example.org/", "file:///etc/", "example.org/a", "https://user:pw@example.org/",
                    "https://example.org/?x=1", "https://example.org/#x", "https://example.org:99999/", "https:///a"):
            with self.subTest(url=bad), self.assertRaises(ValueError):
                pull.check_dashboard_url(bad)


class PullTests(unittest.IsolatedAsyncioTestCase):

    async def test_a_missing_bin_is_fetched_checked_and_uploaded_adc_last(self):
        dashboard, s3 = Dashboard(), FakeBinStore()
        await make_puller(dashboard, s3).pull(BIN, DASHBOARD)
        self.assertEqual(s3.files, {f"{BIN}.{ext}": data for ext, data in make_bin().items()})
        # other requests take the .adc to mean the whole bin is there
        self.assertEqual(s3.puts, [f"{BIN}.roi", f"{BIN}.hdr", f"{BIN}.adc"])
        self.assertEqual(dashboard.requests, [DASHBOARD + f"{BIN}.{ext}" for ext in ("hdr", "adc", "roi")])

    async def test_an_old_style_bin_is_pulled(self):
        files = make_old_bin()
        dashboard = Dashboard({DASHBOARD + f"{OLD_BIN}.{ext}": (200, data) for ext, data in files.items()})
        s3 = FakeBinStore()
        await make_puller(dashboard, s3).pull(OLD_BIN, DASHBOARD)
        self.assertEqual(s3.files, {f"{OLD_BIN}.{ext}": data for ext, data in files.items()})

    async def test_an_error_page_is_not_taken_for_an_old_style_header(self):
        files = dict(make_old_bin(), hdr=b"<html><body>Server error</body></html>")
        dashboard = Dashboard({DASHBOARD + f"{OLD_BIN}.{ext}": (200, data) for ext, data in files.items()})
        s3 = FakeBinStore()
        with self.assertRaises(pull.DashboardUnavailable):
            await make_puller(dashboard, s3).pull(OLD_BIN, DASHBOARD)
        self.assertEqual(s3.puts, [])

    async def test_a_bin_already_in_s3_is_not_fetched(self):
        dashboard = Dashboard()
        s3 = FakeBinStore({f"{BIN}.adc": b"x"})
        await make_puller(dashboard, s3).pull(BIN, DASHBOARD)
        self.assertEqual(dashboard.requests, [])

    async def test_a_bin_the_dashboard_lacks_is_remembered_for_a_while(self):
        dashboard, s3, redis = Dashboard(), FakeBinStore(), FakeRedis()
        puller = make_puller(dashboard, s3, redis)
        for _ in range(2):
            with self.assertRaises(pull.NotOnDashboard):
                await puller.pull("D20240101T010000_IFCB001", DASHBOARD)
        self.assertEqual(len(dashboard.requests), 1)
        self.assertEqual(s3.puts, [])

    async def test_files_that_arent_a_bin_are_not_uploaded(self):
        good = make_bin()
        cases = {
            "an error page with a 200": {"hdr": b"<html><body>Server error</body></html>"},
            "a .roi file cut short": {"roi": good["roi"][:-1]},
            "an .adc file with too few columns": {"adc": b"1,2,3\r\n"},
            "binary instead of text": {"adc": b"\xff\xfe\x00"},
        }
        for name, bad in cases.items():
            with self.subTest(name):
                files = {DASHBOARD + f"{BIN}.{ext}": (200, data) for ext, data in bad.items()}
                s3 = FakeBinStore()
                with self.assertRaises(pull.DashboardUnavailable):
                    await make_puller(Dashboard(files), s3).pull(BIN, DASHBOARD)
                self.assertEqual(s3.puts, [])

    async def test_redirects_errors_and_oversized_files_are_refused(self):
        cases = {
            "a redirect": ({DASHBOARD + f"{BIN}.hdr": (302, b"http://169.254.169.254/")}, {}),
            "a server error": ({DASHBOARD + f"{BIN}.adc": (500, b"")}, {}),
            "a file over the limit": ({}, {"max_file_bytes": 30}),
        }
        for name, (files, kwargs) in cases.items():
            with self.subTest(name):
                dashboard, s3 = Dashboard(files), FakeBinStore()
                with self.assertRaises(pull.DashboardUnavailable):
                    await make_puller(dashboard, s3, **kwargs).pull(BIN, DASHBOARD)
                self.assertEqual(s3.puts, [])
                self.assertNotIn("http://169.254.169.254/", dashboard.requests)

    async def test_only_dashboards_on_the_list_are_pulled_from(self):
        dashboard, s3 = Dashboard(), FakeBinStore()
        with self.assertRaises(pull.DashboardNotListed):
            await make_puller(dashboard, s3, dashboards=make_list(["https://other.example.org/x/"])).pull(BIN, DASHBOARD)
        not_loaded = pull.DashboardList("http://annotate.invalid/dashboards.json")
        with self.assertRaises(pull.DashboardListNotLoaded):
            await make_puller(dashboard, s3, dashboards=not_loaded).pull(BIN, DASHBOARD)
        self.assertEqual((dashboard.requests, s3.puts), ([], []))

    async def test_a_bin_asked_for_at_once_is_fetched_once(self):
        for redis in (FakeRedis(), None):
            with self.subTest(redis=redis is not None):
                dashboard, s3 = Dashboard(delay=0.05), FakeBinStore()
                puller = make_puller(dashboard, s3, redis)
                await asyncio.gather(*(puller.pull(BIN, DASHBOARD) for _ in range(5)))
                self.assertEqual(len(dashboard.requests), 3)
                self.assertEqual(len(s3.puts), 3)

    async def test_pulls_beyond_the_limit_wait_for_a_slot(self):
        bins = [f"D20240101T0{n}0000_IFCB001" for n in range(4)]
        files = {}
        for b in bins:
            files.update({DASHBOARD + f"{b}.{ext}": (200, data) for ext, data in make_bin().items()})
        running, most = 0, 0
        dashboard = Dashboard(files)
        handle = dashboard.handle

        async def counting(request):
            nonlocal running, most
            running += 1
            most = max(most, running)
            await asyncio.sleep(0.02)
            try:
                return await handle(request)
            finally:
                running -= 1

        dashboard.handle = counting
        s3 = FakeBinStore()
        puller = make_puller(dashboard, s3, FakeRedis(), concurrency=2)
        await asyncio.gather(*(puller.pull(b, DASHBOARD) for b in bins))
        self.assertEqual(most, 2)
        self.assertEqual(len(s3.puts), 12)


class DashboardListTests(unittest.IsolatedAsyncioTestCase):

    def make_list(self, respond):
        requests = []

        async def handle(request):
            requests.append(request)
            return respond(len(requests))

        client = httpx.AsyncClient(transport=httpx.MockTransport(handle))
        dashboards = pull.DashboardList("http://annotate-web:8000/dashboards.json", "list-secret",
                                        http_client=client, retry_seconds=0.01)
        return dashboards, requests

    async def test_the_list_is_loaded_with_the_token(self):
        listed = ["https://ifcb-data.whoi.edu/mvco", "https://ifcb-data.whoi.edu/NESLTER_transect/",
                  "file:///etc/", 7]
        dashboards, requests = self.make_list(lambda n: httpx.Response(200, json={"dashboards": listed}))
        with self.assertLogs("raw-data-service.pull", "WARNING"):
            await dashboards.load()
        self.assertEqual(requests[0].headers["authorization"], "Bearer list-secret")
        # dashboards that aren't http(s) URLs are left out
        self.assertEqual(dashboards.urls, {"https://ifcb-data.whoi.edu/mvco/",
                                           "https://ifcb-data.whoi.edu/NESLTER_transect/"})
        dashboards.check("https://ifcb-data.whoi.edu/mvco/")
        with self.assertRaises(pull.DashboardNotListed):
            dashboards.check("https://ifcb-data.whoi.edu/other/")

    async def test_loading_is_tried_until_annotate_answers(self):
        responses = {1: httpx.Response(502), 2: httpx.Response(200, text="<html>starting</html>")}
        dashboards, requests = self.make_list(
            lambda n: responses.get(n, httpx.Response(200, json={"dashboards": [DASHBOARD]})))
        with self.assertRaises(pull.DashboardListNotLoaded):
            dashboards.check(DASHBOARD)
        with self.assertLogs("raw-data-service.pull", "WARNING"):
            await asyncio.wait_for(dashboards.keep_loading(), 5)
        self.assertEqual(len(requests), 3)
        dashboards.check(DASHBOARD)


class S3RoiImagesTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.client = FakeS3Client()
        self.bins, _ = s3_stores(self.client)
        for ext, data in make_bin().items():
            await self.bins.put(f"{BIN}.{ext}", data)
        self.images = pull.S3RoiImages(self.client, "ifcb", "raw/", self.bins)

    async def test_each_image_is_read_from_its_own_bytes(self):
        for n, (width, height) in enumerate(SIZES, 1):
            roi_id = f"{BIN}_{n:05d}"
            self.assertEqual(await self.images.get(roi_id), expected_png(roi_id))
        roi_reads = [r for key, r in self.client.gets if key.endswith(".roi")]
        self.assertEqual(roi_reads, ["bytes=0-11", "bytes=12-21", "bytes=22-27"])
        # the .adc is read once, from where the pull put it
        self.assertEqual([key for key, r in self.client.gets if key.endswith(".adc")], [f"raw/2024/{BIN}.adc"])

    async def test_a_roi_or_bin_not_in_s3_is_a_key_error(self):
        for roi_id in (f"{BIN}_00009", "D20240101T010000_IFCB001_00001"):
            with self.subTest(roi_id=roi_id), self.assertRaises(KeyError):
                await self.images.get(roi_id)

    async def test_old_style_bins_are_read_whole_to_stitch_them(self):
        bin_id = OLD_BIN
        files = make_old_bin()
        for ext, data in files.items():
            await self.bins.put(f"{bin_id}.{ext}", data)
        self.assertEqual(await self.images.get(f"{bin_id}_00002"), expected_png(f"{bin_id}_00002", files))
        self.assertNotIn((f"raw/legacy/{bin_id}.roi", "bytes=12-21"), self.client.gets)


class PngUploaderTests(unittest.IsolatedAsyncioTestCase):

    def uploader(self, client, *args, **kwargs):
        uploader = pull.PngUploader(s3_stores(client)[0], S3RoiStore("ifcb", client, "rois"), *args, **kwargs)
        self.addCleanup(uploader.close)
        return uploader

    async def put_bins(self, client, *bin_ids):
        bins = s3_stores(client)[0]
        for bin_id in bin_ids:
            for ext, data in make_bin().items():
                await bins.put(f"{bin_id}.{ext}", data)

    async def test_every_image_goes_to_s3(self):
        client = FakeS3Client()
        await self.put_bins(client, BIN)
        await self.uploader(client, batch=2).upload(BIN)
        pngs = {key: data for key, data in client.objects.items() if key.startswith("rois/")}
        self.assertEqual(pngs, {f"rois/2024/{BIN}/{n:05d}.png": expected_png(f"{BIN}_{n:05d}")
                                for n in range(1, len(SIZES) + 1)})

    async def test_uploads_run_on_threads_of_their_own(self):
        client = FakeS3Client()
        await self.put_bins(client, BIN)
        lock, running, most, threads = threading.Lock(), 0, 0, set()
        put = client.put_object

        def slow_put(**kwargs):
            nonlocal running, most
            with lock:
                running += 1
                most = max(most, running)
                threads.add(threading.current_thread().name)
            time.sleep(0.05)
            with lock:
                running -= 1
            put(**kwargs)

        client.put_object = slow_put
        await self.uploader(client, concurrency=2).upload(BIN)
        self.assertEqual(most, 2)
        self.assertTrue(all(name.startswith("png-upload") for name in threads), threads)

    async def test_one_bin_at_a_time(self):
        bins_ = [BIN, "D20240101T010000_IFCB001"]
        client = FakeS3Client()
        await self.put_bins(client, *bins_)
        lock, uploading, most = threading.Lock(), set(), 0
        put = client.put_object

        def tracking(**kwargs):
            nonlocal most
            with lock:
                uploading.add(kwargs["Key"].split("/")[2])
                most = max(most, len(uploading))
            time.sleep(0.01)
            put(**kwargs)

        client.put_object = tracking
        uploader = self.uploader(client, FakeRedis(), batch=1)
        uploader._slots.poll_seconds = 0.01

        async def upload(b):
            await uploader.upload(b)
            with lock:
                uploading.discard(b)

        await asyncio.gather(*(upload(b) for b in bins_))
        self.assertEqual(most, 1)
        self.assertEqual(len([k for k in client.objects if k.startswith("rois/")]), 2 * len(SIZES))


class EndpointTests(unittest.IsolatedAsyncioTestCase):
    """The ROI list and image endpoints with an S3-only service."""

    def setUp(self):
        app = main._inner_app
        self.dashboard = Dashboard()
        self.client_s3 = FakeS3Client()
        self.s3, s3_rois = s3_stores(self.client_s3)
        self.cache = FakeRoiStore()
        self.dashboards = make_list()
        state = {
            "capacity_groups": {"fast": 40, "slow": 5},
            "bin_store": self.s3,
            "roi_store": CachingRoiStore(cache=self.cache, s3=s3_rois),
            "dashboard_puller": make_puller(self.dashboard, self.s3, dashboards=self.dashboards),
            "png_uploader": pull.PngUploader(self.s3, S3RoiStore("ifcb", self.client_s3, "rois")),
            "s3_roi_images": pull.S3RoiImages(self.client_s3, "ifcb", "raw", self.s3),
            "background_tasks": set(),
        }
        for name, value in state.items():
            setattr(app.state, name, value)
        self.addCleanup(state["png_uploader"].close)
        self.scopes = ["ifcb:raw:read", "ifcb:raw:pull"]
        app.dependency_overrides[main._auth.dependency] = lambda: TokenInfo(valid=True, scopes=self.scopes)
        self.addCleanup(app.dependency_overrides.clear)
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test")

    async def asyncTearDown(self):
        await self.client.aclose()

    async def get(self, path, **params):
        return await self.client.get(path, params=params)

    async def test_a_missing_bin_is_pulled_listed_and_its_images_served(self):
        r = await self.get(f"/data/rois/{BIN}.json", dashboard=DASHBOARD)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(sorted(r.json()), ["1", "2", "3"])
        self.assertIn(f"raw/2024/{BIN}.roi", self.client_s3.objects)
        r = await self.get(f"/image/roi/{BIN}_00002.png")
        self.assertEqual((r.status_code, r.headers["content-type"]), (200, "image/png"))
        self.assertEqual(r.content, expected_png(f"{BIN}_00002"))
        self.assertEqual((await self.get(f"/image/roi/{BIN}_00009.png")).status_code, 404)
        await asyncio.gather(*main._inner_app.state.background_tasks)
        # every image went to S3; only the one viewed went to the cache
        self.assertEqual(len([k for k in self.client_s3.objects if k.startswith("rois/")]), len(SIZES))
        self.assertEqual(list(self.cache.images), [f"{BIN}_00002"])

    async def test_old_style_pairs_are_listed_as_one_stitched_roi(self):
        # ROIs 1 and 2: one particle split in two (same trigger, overlapping); 3 on its own
        boxes = [(1, 10, 10, 20, 10), (1, 20, 12, 25, 12), (2, 100, 100, 5, 5)]
        for ext, data in make_old_bin(boxes=boxes).items():
            await self.s3.put(f"{OLD_BIN}.{ext}", data)
        r = await self.get(f"/data/rois/{OLD_BIN}.json")
        self.assertEqual(r.status_code, 200)
        rois = r.json()
        self.assertEqual(sorted(rois), ["1", "3"])
        self.assertEqual([rois["1"][k] for k in ("x", "y", "width", "height")], [10, 10, 35, 14])
        self.assertEqual([rois["3"][k] for k in ("width", "height")], [5, 5])
        # the list matches the images: the stitched one is that size, the second half has none
        image = await self.get(f"/image/roi/{OLD_BIN}_00001.png")
        self.assertEqual(Image.open(BytesIO(image.content)).size, (35, 14))
        self.assertEqual((await self.get(f"/image/roi/{OLD_BIN}_00002.png")).status_code, 404)

    async def test_an_image_viewed_before_its_upload_is_kept(self):
        for ext, data in make_bin().items():
            await self.s3.put(f"{BIN}.{ext}", data)
        r = await self.get(f"/image/roi/{BIN}_00003.png")
        self.assertEqual(r.content, expected_png(f"{BIN}_00003"))
        await asyncio.gather(*main._inner_app.state.background_tasks)
        self.assertEqual(self.client_s3.objects[f"rois/2024/{BIN}/00003.png"], r.content)
        self.assertEqual(list(self.cache.images), [f"{BIN}_00003"])

    async def test_without_a_dashboard_a_missing_bin_is_not_pulled(self):
        r = await self.get(f"/data/rois/{BIN}.json")
        self.assertEqual(r.status_code, 404)
        self.assertEqual(self.dashboard.requests, [])

    async def test_pulling_needs_the_pull_scope(self):
        self.scopes = ["ifcb:raw:read"]
        r = await self.get(f"/data/rois/{BIN}.json", dashboard=DASHBOARD)
        self.assertEqual(r.status_code, 403)
        self.assertEqual(self.dashboard.requests, [])

    async def test_dashboard_problems_have_their_own_statuses(self):
        cases = [
            ({"dashboard": "file:///etc/"}, 422),
            ({"dashboard": "https://dashboard.example.org/other/"}, 403),
            ({"dashboard": DASHBOARD}, 404),
        ]
        bin_id = "D20240101T010000_IFCB001"
        for params, status in cases:
            with self.subTest(params=params):
                r = await self.get(f"/data/rois/{bin_id}.json", **params)
                self.assertEqual(r.status_code, status, r.text)
        self.dashboard.files[DASHBOARD + f"{BIN}.roi"] = (500, b"")
        with self.assertLogs("raw-data-service.main", "ERROR"):
            self.assertEqual((await self.get(f"/data/rois/{BIN}.json", dashboard=DASHBOARD)).status_code, 502)
        self.dashboards.urls = None
        r = await self.get(f"/data/rois/{BIN}.json", dashboard=DASHBOARD)
        self.assertEqual((r.status_code, r.headers.get("retry-after")), (503, "30"))


if __name__ == "__main__":
    unittest.main()
