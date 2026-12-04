"""A bucket-size listing does not parse each entry's LastModified.

Parsing that timestamp is most of botocore's cost of listing a large bucket,
and a size listing reads only Key and Size. The listing pages here come from
a ``before-send`` handler, so no request leaves the process.
"""

from __future__ import annotations

from unittest.mock import patch

from botocore.awsrequest import AWSResponse

from lakebench.s3.client import S3Client


class _Raw:
    def __init__(self, body: bytes) -> None:
        self._body = body

    def stream(self, **_kw):
        yield self._body


def _page(keys: dict[str, int]) -> bytes:
    contents = "".join(
        f"<Contents><Key>{k}</Key><LastModified>2026-11-08T21:00:00.000Z</LastModified>"
        f"<ETag>&quot;0&quot;</ETag><Size>{n}</Size><StorageClass>STANDARD</StorageClass>"
        "</Contents>"
        for k, n in keys.items()
    )
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<Name>b</Name><Prefix></Prefix><KeyCount>{len(keys)}</KeyCount>"
        f"<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{contents}"
        "</ListBucketResult>"
    ).encode()


def _client(keys: dict[str, int], seen: list) -> S3Client:
    s3 = S3Client(endpoint="http://127.0.0.1:9", access_key="a", secret_key="b")
    body = _page(keys)

    def answer(request, **_kw):
        return AWSResponse(request.url, 200, {}, _Raw(body))

    def record(parsed, **_kw):
        seen.extend(parsed.get("Contents") or [])

    lister = s3._listing_client()
    lister.meta.events.register("before-send.s3.ListObjectsV2", answer)
    lister.meta.events.register("after-call.s3.ListObjectsV2", record)
    return s3


def test_bucket_size_sums_the_listing_without_parsing_timestamps():
    seen: list = []
    s3 = _client({"d/1": 3, "d/2": 5, ".lakebench/owner.json": 2, "x/3": 7}, seen)
    with patch.object(S3Client, "bucket_exists", return_value=True):
        info = s3.get_bucket_size("b", exclude_prefix="x/")
    assert (info.object_count, info.size_bytes) == (2, 8)
    assert len(seen) == 4
    assert all(obj["LastModified"] == "2026-11-08T21:00:00.000Z" for obj in seen)


def test_other_calls_still_parse_timestamps():
    from datetime import datetime

    s3 = S3Client(endpoint="http://127.0.0.1:9", access_key="a", secret_key="b")
    body = _page({"d/1": 3})

    def answer(request, **_kw):
        return AWSResponse(request.url, 200, {}, _Raw(body))

    s3.raw_client.meta.events.register("before-send.s3.ListObjectsV2", answer)
    obj = s3.raw_client.list_objects_v2(Bucket="b")["Contents"][0]
    assert isinstance(obj["LastModified"], datetime)


def test_a_tuple_prefix_leaves_out_every_prefix_in_it():
    seen: list = []
    keys = {
        "d/1": 3,
        "d/2": 5,
        "_checkpoints/incremental/p": 11,
        "_ml_loop/runs/r/periods.json": 100,
    }
    s3 = _client(keys, seen)
    with patch.object(S3Client, "bucket_exists", return_value=True):
        info = s3.get_bucket_size("b", exclude_prefix=("_checkpoints/incremental/", "_ml_loop/"))
    assert (info.object_count, info.size_bytes) == (2, 8)
    assert len(seen) == 4


def test_the_gold_figure_of_a_run_that_wrote_no_loop_prefix_is_the_same_with_the_tuple():
    from lakebench.metrics.collector import GOLD_INCREMENTAL_PREFIX

    keys = {"gold/a": 3, "gold/b": 5, f"{GOLD_INCREMENTAL_PREFIX}app/p": 1000}
    with patch.object(S3Client, "bucket_exists", return_value=True):
        single = _client(keys, []).get_bucket_size("b", exclude_prefix=GOLD_INCREMENTAL_PREFIX)
        both = _client(keys, []).get_bucket_size(
            "b", exclude_prefix=(GOLD_INCREMENTAL_PREFIX, "_ml_loop/")
        )
    assert (
        (single.object_count, single.size_bytes) == (both.object_count, both.size_bytes) == (2, 8)
    )


def test_the_collector_leaves_the_loop_prefix_out_of_gold_alone():
    from lakebench.metrics.collector import GOLD_INCREMENTAL_PREFIX, MetricsCollector

    keys = {"d/1": 3, "_ml_loop/runs/r/periods.json": 100, f"{GOLD_INCREMENTAL_PREFIX}p": 1000}
    s3 = _client(keys, [])
    collector = MetricsCollector()
    collector.start_run("r", "d", {})
    with patch.object(S3Client, "bucket_exists", return_value=True):
        collector.record_actual_sizes(s3, "bronze", "silver", "gold")
    run = collector.current_run
    # Gold counts its tables only; the other layers count every object.
    assert run.gold_size_gb * 1024**3 == 3
    assert run.bronze_size_gb * 1024**3 == 1103
    assert run.silver_size_gb * 1024**3 == 1103
