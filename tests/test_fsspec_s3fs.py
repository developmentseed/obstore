from __future__ import annotations

import gc
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import pytest
from fsspec.registry import _registry

from obstore.fsspec import FsspecStore

if TYPE_CHECKING:
    from obstore.store import ClientConfig, S3Config

s3fs = pytest.importorskip("s3fs")


@pytest.fixture(autouse=True)
def cleanup_registry():
    """Keep the global fsspec registry clean across tests."""
    yield
    _registry.clear()
    gc.collect()


def _make_pair(
    minio_bucket: tuple[S3Config, ClientConfig],
) -> tuple[FsspecStore, s3fs.S3FileSystem, str]:
    s3_config, client_options = minio_bucket
    bucket = s3_config.get("bucket")
    assert bucket is not None
    endpoint = s3_config.get("endpoint")
    assert endpoint is not None

    ob_fs = FsspecStore(
        "s3",
        config=s3_config,
        client_options=client_options,
    )
    ref_fs = s3fs.S3FileSystem(
        key=s3_config.get("access_key_id"),
        secret=s3_config.get("secret_access_key"),
        endpoint_url=endpoint,
        anon=False,
        use_listings_cache=False,
    )
    return ob_fs, ref_fs, bucket


def _normalize_detail(entries: list[dict[str, object]]) -> list[tuple[str, str, int]]:
    return sorted(
        (str(e["name"]), str(e["type"]), int(e.get("size", 0) or 0)) for e in entries
    )


def test_s3fs_parity_pipe_cat_and_exists(
    minio_bucket: tuple[S3Config, ClientConfig],
):
    ob_fs, ref_fs, bucket = _make_pair(minio_bucket)
    key = f"{bucket}/parity/hello.bin"
    payload = b"hello geospatial world\nline two\n"

    ob_fs.pipe_file(key, payload)

    assert ob_fs.exists(key) == ref_fs.exists(key) is True
    assert ob_fs.cat_file(key) == ref_fs.cat_file(key) == payload
    assert ob_fs.cat_file(key, start=6, end=16) == ref_fs.cat_file(
        key,
        start=6,
        end=16,
    )

    missing = f"{bucket}/parity/does-not-exist.bin"
    assert ob_fs.exists(missing) == ref_fs.exists(missing) is False
    with pytest.raises(FileNotFoundError):
        ob_fs.cat_file(missing)
    with pytest.raises(FileNotFoundError):
        ref_fs.cat_file(missing)


def test_s3fs_parity_ls_info_and_isdir(
    minio_bucket: tuple[S3Config, ClientConfig],
):
    ob_fs, ref_fs, bucket = _make_pair(minio_bucket)
    files = {
        f"{bucket}/afile": b"alpha",
        f"{bucket}/dir/bfile": b"beta-data",
        f"{bucket}/dir/sub/cfile": b"gamma",
    }
    ob_fs.pipe(files)

    assert sorted(ob_fs.ls(bucket, detail=False, refresh=True)) == sorted(
        ref_fs.ls(bucket, detail=False, refresh=True),
    )
    assert _normalize_detail(
        ob_fs.ls(bucket, detail=True, refresh=True),
    ) == _normalize_detail(ref_fs.ls(bucket, detail=True, refresh=True))

    assert sorted(ob_fs.find(bucket, detail=False)) == sorted(
        ref_fs.find(bucket, detail=False),
    )

    ob_dir = ob_fs.info(f"{bucket}/dir")
    ref_dir = ref_fs.info(f"{bucket}/dir")
    assert ob_dir["type"] == ref_dir["type"] == "directory"
    assert ob_dir["name"] == ref_dir["name"] == f"{bucket}/dir"

    ob_file = ob_fs.info(f"{bucket}/dir/bfile")
    ref_file = ref_fs.info(f"{bucket}/dir/bfile")
    assert ob_file["type"] == ref_file["type"] == "file"
    assert ob_file["size"] == ref_file["size"] == len(b"beta-data")

    assert ob_fs.isdir(f"{bucket}/dir") == ref_fs.isdir(f"{bucket}/dir") is True
    assert (
        ob_fs.isdir(f"{bucket}/dir/bfile")
        == ref_fs.isdir(f"{bucket}/dir/bfile")
        is False
    )

    with pytest.raises(FileNotFoundError):
        ob_fs.info(f"{bucket}/dir/missing")
    with pytest.raises(FileNotFoundError):
        ref_fs.info(f"{bucket}/dir/missing")


def test_s3fs_parity_put_get_cp_and_rm(
    minio_bucket: tuple[S3Config, ClientConfig],
):
    ob_fs, ref_fs, bucket = _make_pair(minio_bucket)
    payload = b"0123456789abcdef" * 8
    src_key = f"{bucket}/io/src.bin"
    dst_key = f"{bucket}/io/dst.bin"

    with TemporaryDirectory() as tmp:
        local_in = Path(tmp) / "in.bin"
        local_in.write_bytes(payload)
        ob_fs.put(str(local_in), src_key)

        ob_out = Path(tmp) / "ob_out.bin"
        ref_out = Path(tmp) / "ref_out.bin"
        ob_fs.get(src_key, str(ob_out))
        ref_fs.get(src_key, str(ref_out))
        assert ob_out.read_bytes() == ref_out.read_bytes() == payload

    ob_fs.cp(src_key, dst_key)
    assert ob_fs.cat_file(dst_key) == ref_fs.cat_file(dst_key) == payload

    ob_fs.rm(src_key)
    assert ob_fs.exists(src_key) == ref_fs.exists(src_key) is False
    ref_fs.rm(dst_key)
    assert ob_fs.exists(dst_key) == ref_fs.exists(dst_key) is False


def test_s3fs_parity_cat_ranges_and_cat_batch(
    minio_bucket: tuple[S3Config, ClientConfig],
):
    ob_fs, ref_fs, bucket = _make_pair(minio_bucket)
    data1 = os.urandom(4096)
    data2 = os.urandom(4096)
    k1 = f"{bucket}/ranges/one.bin"
    k2 = f"{bucket}/ranges/two.bin"
    ob_fs.pipe({k1: data1, k2: data2})

    assert ob_fs.cat([k1, k2]) == ref_fs.cat([k1, k2]) == {k1: data1, k2: data2}

    paths = [k1, k1, k2]
    starts = [10, 40, 128]
    ends = [35, 100, 256]
    assert ob_fs.cat_ranges(paths, starts, ends) == ref_fs.cat_ranges(
        paths,
        starts,
        ends,
    )


def test_s3fs_parity_open_seek_and_readline(
    minio_bucket: tuple[S3Config, ClientConfig],
):
    ob_fs, ref_fs, bucket = _make_pair(minio_bucket)
    key = f"{bucket}/stream/lines.txt"
    payload = b"first line\nsecond line\nthird line\n"
    ob_fs.pipe_file(key, payload)

    with ob_fs.open(key, "rb") as ob_f, ref_fs.open(key, "rb") as ref_f:
        assert ob_f.readline() == ref_f.readline() == b"first line\n"
        assert ob_f.tell() == ref_f.tell()
        assert ob_f.seek(0) == ref_f.seek(0) == 0
        assert ob_f.read(5) == ref_f.read(5) == b"first"
        assert ob_f.readlines() == ref_f.readlines()
