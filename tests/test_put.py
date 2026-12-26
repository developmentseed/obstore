from __future__ import annotations

import io
import itertools
import os
import threading
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any

import pytest

from obstore.exceptions import AlreadyExistsError
from obstore.store import LocalStore, MemoryStore

if TYPE_CHECKING:
    import sys
    from pathlib import Path

    if sys.version_info >= (3, 12):
        from collections.abc import Buffer
    else:
        from typing_extensions import Buffer


def test_put_non_multipart():
    store = MemoryStore()

    store.put("file1.txt", b"foo", use_multipart=False)
    assert store.get("file1.txt").bytes() == b"foo"


def test_put_non_multipart_sync_iterable():
    store = MemoryStore()

    b = b"the quick brown fox jumps over the lazy dog,"
    iterator = itertools.repeat(b, 5)
    store.put("file1.txt", iterator, use_multipart=False)
    assert store.get("file1.txt").bytes() == (b * 5)


@pytest.mark.asyncio
async def test_put_non_multipart_async_iterable():
    store = MemoryStore()

    b = b"the quick brown fox jumps over the lazy dog,"

    async def it():
        for _ in range(5):
            yield b"the quick brown fox jumps over the lazy dog,"

    await store.put_async("file1.txt", it(), use_multipart=False)
    assert store.get("file1.txt").bytes() == (b * 5)


def test_put_multipart_one_chunk():
    store = MemoryStore()

    store.put("file1.txt", b"foo", use_multipart=True)
    assert store.get("file1.txt").bytes() == b"foo"


def test_put_multipart_large():
    store = MemoryStore()

    data = b"the quick brown fox jumps over the lazy dog," * 5000
    path = "big-data.txt"

    store.put(path, data, use_multipart=True)
    assert store.get(path).bytes() == data


def test_put_mode():
    store = MemoryStore()

    store.put("file1.txt", b"foo")
    store.put("file1.txt", b"bar", mode="overwrite")

    with pytest.raises(AlreadyExistsError):
        store.put("file1.txt", b"foo", mode="create")

    assert store.get("file1.txt").bytes() == b"bar"


@pytest.mark.asyncio
async def test_put_async_iterable():
    store = MemoryStore()

    data = b"the quick brown fox jumps over the lazy dog," * 50_000
    path = "big-data.txt"

    await store.put_async(path, data)

    resp = await store.get_async(path)
    stream = resp.stream(min_chunk_size=0)
    new_path = "new-path.txt"
    await store.put_async(new_path, stream)

    assert store.get(new_path).bytes() == data


def test_put_sync_iterable():
    store = MemoryStore()

    b = b"the quick brown fox jumps over the lazy dog,"
    iterator = itertools.repeat(b, 50_000)
    data = b * 50_000
    path = "big-data.txt"

    store.put(path, iterator)

    assert store.get(path).bytes() == data


def test_put_sync_iterable_local_store():
    """Issue #450."""
    with TemporaryDirectory() as tmpdir:
        store = LocalStore(tmpdir)

        b = b"the quick brown fox jumps over the lazy dog,"
        iterator = itertools.repeat(b, 50_000)
        data = b * 50_000
        path = "big-data.txt"

        store.put(path, iterator)

        assert store.get(path).bytes() == data


CHUNK_SIZE = 1024


@pytest.mark.parametrize("nbytes", [0, 1, CHUNK_SIZE - 1, CHUNK_SIZE, CHUNK_SIZE + 1])
def test_put_multipart_buffer_chunk_boundaries(nbytes: int):
    """Buffers are chunked correctly regardless of alignment to chunk_size."""
    store = MemoryStore()
    data = bytes(range(256)) * (nbytes // 256 + 1)
    data = data[:nbytes]

    store.put("file1.txt", data, use_multipart=True, chunk_size=CHUNK_SIZE)

    assert store.get("file1.txt").bytes() == data


@pytest.mark.parametrize("wrapper", [bytes, bytearray, memoryview])
def test_put_multipart_buffer_types(
    wrapper: type[bytes | bytearray | memoryview],
):
    """Any buffer-protocol input is uploaded verbatim."""
    store = MemoryStore()
    data = b"the quick brown fox jumps over the lazy dog," * 500

    store.put("file1.txt", wrapper(data), use_multipart=True, chunk_size=CHUNK_SIZE)

    assert store.get("file1.txt").bytes() == data


def test_put_multipart_buffer_slice():
    """A memoryview into the middle of a larger buffer uploads only its own bytes."""
    store = MemoryStore()
    backing = bytes(range(256)) * 40
    view = memoryview(backing)[1000:8000]

    store.put("file1.txt", view, use_multipart=True, chunk_size=CHUNK_SIZE)

    assert store.get("file1.txt").bytes() == backing[1000:8000]


def test_put_multipart_buffer_local_store():
    """The buffer multipart path round-trips through a store with real parts."""
    with TemporaryDirectory() as tmpdir:
        store = LocalStore(tmpdir)
        data = b"the quick brown fox jumps over the lazy dog," * 500

        store.put("big-data.txt", data, use_multipart=True, chunk_size=CHUNK_SIZE)

        assert store.get("big-data.txt").bytes() == data


FILE_DATA = bytes(range(256)) * 1000
UPLOADS = [
    {"use_multipart": False},
    {"use_multipart": True, "chunk_size": 100_000},
    {"chunk_size": 100_000},
    {},
]


class _ShortReads(io.RawIOBase):
    """Returns less than asked for, as unbuffered files may."""

    def __init__(self, data: bytes) -> None:
        self.inner = io.BytesIO(data)

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def seek(self, offset: int, whence: int = 0) -> int:
        return self.inner.seek(offset, whence)

    def tell(self) -> int:
        return self.inner.tell()

    def readinto(self, buffer: Buffer) -> int:
        return self.inner.readinto(memoryview(buffer)[:12_345])


class _ReusedBuffer(io.BytesIO):
    """Returns the same buffer from every read, with new content."""

    def __init__(self, data: bytes) -> None:
        super().__init__(data)
        self.buffer = bytearray(50_000)

    def read(self, size: int | None = -1) -> memoryview:  # type: ignore[override]
        view = memoryview(self.buffer)
        if size is not None and size >= 0:
            view = view[:size]
        return view[: self.readinto(view)]


@pytest.mark.parametrize("kwargs", UPLOADS)
def test_put_file(kwargs: dict[str, Any], tmp_path: Path):
    path = tmp_path / "file"
    path.write_bytes(FILE_DATA)
    store = MemoryStore()

    with path.open("rb") as file, path.open("rb", buffering=0) as unbuffered:
        for source in [
            path,
            file,
            unbuffered,
            io.BytesIO(FILE_DATA),
            _ShortReads(FILE_DATA),
            _ReusedBuffer(FILE_DATA),
        ]:
            store.put("file", source, **kwargs)
            assert store.get("file").bytes() == FILE_DATA


@pytest.mark.parametrize("kwargs", UPLOADS)
def test_put_file_from_position(kwargs: dict[str, Any]):
    store = MemoryStore()
    file = io.BytesIO(FILE_DATA)
    file.seek(1000)
    store.put("file", file, **kwargs)
    assert store.get("file").bytes() == FILE_DATA[1000:]

    # Nothing is left.
    store.put("file", file, **kwargs)
    assert store.get("file").bytes() == b""


@pytest.mark.parametrize("kwargs", [*UPLOADS, {"mode": "create"}])
def test_put_pipe(kwargs: dict[str, Any]):
    """A pipe can't tell its size."""
    store = MemoryStore()
    read_fd, write_fd = os.pipe()

    def feed() -> None:
        with os.fdopen(write_fd, "wb") as file:
            file.write(FILE_DATA)

    thread = threading.Thread(target=feed)
    thread.start()
    with os.fdopen(read_fd, "rb") as file:
        store.put("file", file, **kwargs)
    thread.join()
    assert store.get("file").bytes() == FILE_DATA


@pytest.mark.parametrize("kwargs", UPLOADS)
def test_put_file_error(kwargs: dict[str, Any]):
    """If reading fails, nothing is uploaded."""

    class Failing(io.BytesIO):
        def read(self, size: int | None = -1) -> bytes:
            if self.tell() > 0:
                raise RuntimeError("read failed")
            return super().read(min(size or 0, 1000))

    store = MemoryStore()
    with pytest.raises(RuntimeError, match="read failed"):
        store.put("file", Failing(FILE_DATA), **kwargs)
    with pytest.raises(FileNotFoundError):
        store.head("file")


def test_put_text_file():
    with pytest.raises(TypeError, match="binary file-like object"):
        MemoryStore().put("file", io.StringIO("text"))  # type: ignore[arg-type]
