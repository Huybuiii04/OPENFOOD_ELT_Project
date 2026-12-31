"""Crawler and checkpoint tests against an in-memory S3 and a fake API."""
import asyncio
import csv
import io
import json
import re
import sys
import types
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "airflow" / "scripts"
CHECKPOINT = "checkpoint/checkpoint.json"
real_sleep = asyncio.sleep


class FakeS3Hook:
    store = {}

    def __init__(self, **kwargs):
        pass

    def create_bucket(self, **kwargs):
        pass

    def check_for_key(self, key, bucket):
        return key in self.store

    def read_key(self, key, bucket):
        return self.store[key]

    def list_keys(self, bucket_name, prefix):
        return [k for k in self.store if k.startswith(prefix)]

    def load_string(self, string_data, key, bucket_name, replace):
        self.store[key] = string_data


class FakeApi:
    """Stands in for aiohttp.ClientSession; every page holds 100 products."""

    def __init__(self):
        self.requests = []
        self.failing_pages = set()
        self.null_nutriments_pages = set()
        self.headers = None

    def __call__(self, headers=None):
        self.headers = headers
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    def get(self, url, **kwargs):
        page = int(re.search(r"page=(\d+)", url).group(1))
        self.requests.append((page, asyncio.get_running_loop().time()))
        return FakeResponse(self, page)


class FakeResponse:
    def __init__(self, api, page):
        self.api, self.page = api, page
        self.status = 504 if page in api.failing_pages else 200

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self):
        nutriments = None if self.page in self.api.null_nutriments_pages else {"energy_100g": 0}
        return {
            "products": [
                {"id": f"{self.page}-{i}", "product_name": 'a, "b"\nc', "nutriments": nutriments}
                for i in range(100)
            ]
        }


@pytest.fixture
def crawler(monkeypatch):
    s3_module = types.ModuleType("airflow.providers.amazon.aws.hooks.s3")
    s3_module.S3Hook = FakeS3Hook
    parts = s3_module.__name__.split(".")
    for i in range(1, len(parts)):
        name = ".".join(parts[:i])
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(sys.modules, s3_module.__name__, s3_module)
    monkeypatch.syspath_prepend(str(SCRIPTS))
    for name in ("checkpoint", "uploadS3", "Crawl_API"):
        monkeypatch.delitem(sys.modules, name, raising=False)

    import Crawl_API

    async def no_wait(_seconds):
        await real_sleep(0)

    FakeS3Hook.store = {}
    api = FakeApi()
    monkeypatch.setattr(Crawl_API.aiohttp, "ClientSession", api)
    monkeypatch.setattr(asyncio, "sleep", no_wait)
    monkeypatch.setattr(Crawl_API, "REQUEST_DELAY", 0)
    monkeypatch.setattr(Crawl_API, "TOTAL_PAGES", 20)
    Crawl_API.api = api
    return Crawl_API


def uploaded_rows():
    return {
        key: len(list(csv.reader(io.StringIO(body)))) - 1
        for key, body in FakeS3Hook.store.items()
        if key.endswith(".csv")
    }


def checkpoint():
    return json.loads(FakeS3Hook.store[CHECKPOINT])


def test_splits_files_at_10000_rows(crawler, monkeypatch):
    monkeypatch.setattr(crawler, "TOTAL_PAGES", 250)
    crawler.run_crawl()
    assert uploaded_rows() == {
        "bronze/product_part_1.csv": 10000,
        "bronze/product_part_2.csv": 10000,
        "bronze/product_part_3.csv": 5000,
    }
    assert checkpoint() == {"last_crawled_page": 250, "next_batch_number": 4}


def test_new_cycle_starts_at_page_1_without_overwriting(crawler):
    crawler.run_crawl()
    first_file = FakeS3Hook.store["bronze/product_part_1.csv"]
    crawler.api.requests.clear()
    crawler.run_crawl()
    assert sorted(page for page, _ in crawler.api.requests) == list(range(1, 21))
    assert FakeS3Hook.store["bronze/product_part_1.csv"] == first_file
    assert "bronze/product_part_2.csv" in FakeS3Hook.store


def test_failed_page_fails_the_run_and_keeps_the_checkpoint(crawler):
    crawler.api.failing_pages.add(15)
    with pytest.raises(RuntimeError, match="page 15"):
        crawler.run_crawl()
    assert CHECKPOINT not in FakeS3Hook.store

    crawler.api.failing_pages.clear()
    crawler.run_crawl()
    assert sum(uploaded_rows().values()) == 2000


def test_null_nutriments_do_not_crash(crawler):
    crawler.api.null_nutriments_pages.add(7)
    crawler.run_crawl()
    assert sum(uploaded_rows().values()) == 2000


def test_old_checkpoint_continues_after_the_last_file(crawler):
    FakeS3Hook.store.update({
        CHECKPOINT: '{"last_crawled_page": 5}',
        "bronze/product_part_9.csv": "x",
        "bronze/product_part_10.csv": "x",
    })
    crawler.run_crawl()
    assert min(page for page, _ in crawler.api.requests) == 6
    assert "bronze/product_part_11.csv" in FakeS3Hook.store


def test_unreadable_checkpoint_fails(crawler):
    FakeS3Hook.store[CHECKPOINT] = "not json"
    with pytest.raises(RuntimeError, match="Checkpoint load error"):
        crawler.run_crawl()


def test_requests_are_spaced(crawler, monkeypatch):
    monkeypatch.setattr(asyncio, "sleep", real_sleep)
    monkeypatch.setattr(crawler, "REQUEST_DELAY", 0.2)
    crawler.run_crawl()
    times = [t for _, t in crawler.api.requests]
    gaps = [later - earlier for earlier, later in zip(times, times[1:])]
    # Allow for timer resolution (about 15 ms on Windows)
    assert min(gaps) > 0.1
    assert times[-1] - times[0] > 0.2 * 19 - 0.1


def test_client_identifies_itself(crawler):
    crawler.run_crawl()
    assert crawler.api.headers["User-Agent"]
