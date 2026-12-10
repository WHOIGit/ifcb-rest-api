"""Tests for pulling bins from dashboards (raw-data-service/pull.py).

Run from raw/: python -m unittest discover -s tests -t .
"""
import asyncio
import importlib
import os
import unittest
from io import BytesIO

import httpx
from amplify_auth.client import TokenInfo
from ifcbkit.stores import AsyncBinStore, AsyncRoiStore
from ifcbkit.stores.caching import CachingRoiStore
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


class DrawerTests(unittest.IsolatedAsyncioTestCase):

    def make_drawer(self, s3, redis=None):
        self.cache, self.s3_rois = FakeRoiStore(), FakeRoiStore()
        return pull.ImageDrawer(s3, self.cache, self.s3_rois, redis)

    async def uploaded(self, drawer):
        await asyncio.gather(*drawer._uploads)

    async def test_a_bin_only_in_s3_is_drawn_into_the_cache_then_s3(self):
        s3 = FakeBinStore({f"{BIN}.{ext}": data for ext, data in make_bin().items()})
        drawer = self.make_drawer(s3)
        self.assertTrue(await drawer.draw(BIN))
        roi_ids = [f"{BIN}_{n:05d}" for n in range(1, len(SIZES) + 1)]
        self.assertEqual(sorted(self.cache.images), roi_ids)
        image = Image.open(BytesIO(self.cache.images[roi_ids[1]]))
        self.assertEqual((image.format, image.size, image.getpixel((0, 0))), ("PNG", SIZES[1], 20))
        await self.uploaded(drawer)
        self.assertEqual(self.s3_rois.images, self.cache.images)

    async def test_a_bin_is_drawn_once(self):
        for redis in (FakeRedis(), None):
            with self.subTest(redis=redis is not None):
                s3 = FakeBinStore({f"{BIN}.{ext}": data for ext, data in make_bin().items()})
                drawer = self.make_drawer(s3, redis)
                await asyncio.gather(*(drawer.draw(BIN) for _ in range(5)))
                await self.uploaded(drawer)
                # a ROI number the bin doesn't have doesn't draw it again
                self.assertTrue(await drawer.draw(BIN))
                self.assertEqual(s3.gets, [f"{BIN}.adc", f"{BIN}.roi"])

    async def test_a_bin_is_drawn_again_if_its_images_didnt_reach_s3(self):
        s3 = FakeBinStore({f"{BIN}.{ext}": data for ext, data in make_bin().items()})
        drawer = self.make_drawer(s3)

        async def fail(roi_id, image_data):
            raise OSError("S3 unreachable")

        self.s3_rois.put = fail
        with self.assertLogs("raw-data-service.pull", "ERROR"):
            await drawer.draw(BIN)
            await self.uploaded(drawer)
        await drawer.draw(BIN)
        self.assertEqual(s3.gets, [f"{BIN}.adc", f"{BIN}.roi"] * 2)

    async def test_a_bin_not_in_s3_is_not_drawn(self):
        drawer = self.make_drawer(FakeBinStore())
        self.assertFalse(await drawer.draw(BIN))
        self.assertEqual(self.cache.images, {})


class EndpointTests(unittest.IsolatedAsyncioTestCase):
    """The ROI list and image endpoints with an S3-only service."""

    def setUp(self):
        app = main._inner_app
        self.dashboard = Dashboard()
        self.s3 = FakeBinStore()
        cache, s3_rois = FakeRoiStore(), FakeRoiStore()
        self.dashboards = make_list()
        state = {
            "capacity_groups": {"fast": 40, "slow": 5},
            "bin_store": self.s3,
            "roi_store": CachingRoiStore(cache=cache, s3=s3_rois),
            "dashboard_puller": make_puller(self.dashboard, self.s3, dashboards=self.dashboards),
            "image_drawer": pull.ImageDrawer(self.s3, cache, s3_rois),
            "background_tasks": set(),
        }
        for name, value in state.items():
            setattr(app.state, name, value)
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
        r = await self.get(f"/image/roi/{BIN}_00002.png")
        self.assertEqual((r.status_code, r.headers["content-type"]), (200, "image/png"))
        self.assertEqual(Image.open(BytesIO(r.content)).size, SIZES[1])
        self.assertEqual((await self.get(f"/image/roi/{BIN}_00009.png")).status_code, 404)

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
