use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use indexmap::IndexMap;
use object_store::path::Path;
use object_store::{
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, UpdateVersion,
    WriteMultipart,
};
use pyo3::exceptions::{PyStopAsyncIteration, PyStopIteration, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedStr;
use pyo3::types::PyDict;
use pyo3::{intern, IntoPyObjectExt};
use pyo3_async_runtimes::tokio::get_runtime;
use pyo3_bytes::PyBytes;
use pyo3_io::{PyBinaryRead, PyBinaryReadSeek};
use pyo3_object_store::{PyObjectStore, PyObjectStoreResult, PyPath};

use crate::attributes::PyAttributes;
use crate::tags::PyTagSet;

pub(crate) struct PyPutMode(PutMode);

impl<'py> FromPyObject<'_, 'py> for PyPutMode {
    type Error = PyErr;

    fn extract(obj: Borrowed<'_, 'py, PyAny>) -> Result<Self, Self::Error> {
        if let Ok(s) = obj.extract::<PyBackedStr>() {
            let s = s.to_ascii_lowercase();
            match s.as_str() {
                "create" => Ok(Self(PutMode::Create)),
                "overwrite" => Ok(Self(PutMode::Overwrite)),
                _ => Err(PyValueError::new_err(format!(
                    "Unexpected input for PutMode: {s}"
                ))),
            }
        } else {
            let update_version = obj.extract::<PyUpdateVersion>()?;
            Ok(Self(PutMode::Update(update_version.0)))
        }
    }
}

pub(crate) struct PyUpdateVersion(UpdateVersion);

impl<'py> FromPyObject<'_, 'py> for PyUpdateVersion {
    type Error = PyErr;

    fn extract(obj: Borrowed<'_, 'py, PyAny>) -> Result<Self, Self::Error> {
        // Can't use derive(FromPyObject) when all fields have default values
        let dict = obj.extract::<HashMap<String, Bound<PyAny>>>()?;
        Ok(Self(UpdateVersion {
            e_tag: dict.get("e_tag").map(|x| x.extract()).transpose()?,
            version: dict.get("version").map(|x| x.extract()).transpose()?,
        }))
    }
}

/// Sources to `put` that are pull-based. I.e. we can pull a specific number of bytes from them.
pub(crate) enum PullSource {
    File(File),
    /// Only has to support seeking if we need to know its size.
    FileLike(PyBinaryRead),
}

impl PullSource {
    /// The number of bytes left to read, or `None` if the source can't tell, like a pipe.
    fn remaining(&mut self) -> PyObjectStoreResult<Option<usize>> {
        fn remaining(mut file: impl Seek) -> std::io::Result<Option<usize>> {
            let Ok(pos) = file.stream_position() else {
                return Ok(None);
            };
            let Ok(end) = file.seek(SeekFrom::End(0)) else {
                return Ok(None);
            };
            // This must not fail silently, or we would upload nothing.
            file.seek(SeekFrom::Start(pos))?;
            Ok(Some(end.saturating_sub(pos).try_into().unwrap()))
        }

        match self {
            Self::File(f) => Ok(remaining(f)?),
            Self::FileLike(f) => {
                Python::attach(
                    |py| match f.as_py_object().bind(py).extract::<PyBinaryReadSeek>() {
                        Ok(file) => Ok(remaining(file.into_bound(py))?),
                        Err(_) => Ok(None),
                    },
                )
            }
        }
    }

    /// Whether to use multipart uploads.
    fn use_multipart(&mut self, chunk_size: NonZeroUsize) -> PyObjectStoreResult<bool> {
        // As for push-based sources, don't buffer data of unknown size into memory.
        let remaining = self.remaining()?.unwrap_or(usize::MAX);
        Ok(remaining > chunk_size.get())
    }

    /// Read at most `size` bytes, or `None` at the end of the source.
    ///
    /// For a file-like object this keeps the `bytes` that Python returns instead of copying them.
    fn read(&mut self, size: usize) -> PyObjectStoreResult<Option<Bytes>> {
        let chunk = match self {
            Self::File(f) => {
                let mut buf = Vec::with_capacity(size);
                f.take(size as u64).read_to_end(&mut buf)?;
                Bytes::from(buf)
            }
            Self::FileLike(f) => Python::attach(|py| {
                let bytes = f.bind(py).read_bytes(size)?;
                Ok::<_, PyErr>(bytes.extract::<PyBytes>()?.into_inner())
            })?,
        };
        Ok((!chunk.is_empty()).then_some(chunk))
    }

    /// The chunks that are left, of at most `size` bytes. Some sources, like sockets, return less.
    fn chunks(&mut self, size: usize) -> impl Iterator<Item = PyObjectStoreResult<Bytes>> + '_ {
        std::iter::from_fn(move || self.read(size).transpose())
    }

    fn read_all(&mut self) -> PyObjectStoreResult<PutPayload> {
        let mut chunks = vec![];
        // Usually this is everything.
        if let Some(remaining) = self.remaining()? {
            chunks.extend(self.read(remaining)?);
        }
        // But a source can return less than asked for, not know its size, or grow in the meantime.
        for chunk in self.chunks(1024 * 1024) {
            chunks.push(chunk?);
        }
        Ok(PutPayload::from_iter(chunks))
    }
}

/// Sources to `put` that are push-based and synchronous.
///
/// I.e. we don't know how large each chunk will be before we receive it.
pub(crate) enum SyncPushSource {
    /// A Python Iterator: An object with a __next__ method that returns a buffer protocol object
    /// (anything that can be extracted into `PyBytes`)
    Iterator(Py<PyAny>),
}

impl SyncPushSource {
    fn next_chunk(&mut self) -> PyObjectStoreResult<Option<Bytes>> {
        match self {
            Self::Iterator(iter) => {
                Python::attach(|py| match iter.call_method0(py, intern!(py, "__next__")) {
                    Ok(item) => {
                        let buf = item.extract::<PyBytes>(py)?;
                        Ok(Some(buf.into_inner()))
                    }
                    Err(err) => {
                        if err.is_instance_of::<PyStopIteration>(py) {
                            Ok(None)
                        } else {
                            Err(err.into())
                        }
                    }
                })
            }
        }
    }

    fn read_all(&mut self) -> PyObjectStoreResult<PutPayload> {
        let buffers = self.into_iter().collect::<PyObjectStoreResult<Vec<_>>>()?;
        Ok(PutPayload::from_iter(buffers))
    }
}

impl Iterator for SyncPushSource {
    type Item = PyObjectStoreResult<Bytes>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_chunk().transpose()
    }
}

/// Sources to `put` that are push-based and asynchronous.
///
/// I.e. we don't know how large each chunk will be before we receive it.
pub(crate) enum AsyncPushSource {
    /// A Python Async Iterator: An object with an __anext__ method that returns a buffer protocol
    /// object (anything that can be extracted into `PyBytes`)
    AsyncIterator(Py<PyAny>),
}

impl AsyncPushSource {
    async fn read_all(&mut self) -> PyObjectStoreResult<PutPayload> {
        let mut buffers = vec![];
        while let Some(buf) = self.next_chunk().await? {
            buffers.push(buf);
        }
        Ok(PutPayload::from_iter(buffers))
    }

    async fn next_chunk(&mut self) -> PyObjectStoreResult<Option<Bytes>> {
        match self {
            Self::AsyncIterator(iter) => {
                // Note: we have to acquire the GIL once to create the future and a separate time
                // to extract the result of the future.
                let future = Python::attach(|py| {
                    let coroutine = iter.bind(py).call_method0(intern!(py, "__anext__"))?;
                    pyo3_async_runtimes::tokio::into_future(coroutine)
                })?;

                // This await needs to happen outside of Python::attach because you can't use
                // await in a sync closure
                let future_result = future.await;

                Python::attach(|py| match future_result {
                    Ok(result) => {
                        let buf = result.extract::<PyBytes>(py)?;
                        Ok(Some(buf.into_inner()))
                    }
                    Err(err) => {
                        if err.is_instance_of::<PyStopAsyncIteration>(py) {
                            Ok(None)
                        } else {
                            Err(err.into())
                        }
                    }
                })
            }
        }
    }
}

// #[derive(Debug)]
pub(crate) enum PutInput {
    /// A buffer protocol object
    Buffer(Bytes),

    /// Input that we can pull from
    Pull(PullSource),

    /// Input that gives us chunks of unknown size, synchronously
    SyncPush(SyncPushSource),

    /// Input that gives us chunks of unknown size, asynchronously
    AsyncPush(AsyncPushSource),
}

impl PutInput {
    /// Whether to use multipart uploads.
    fn use_multipart(&mut self, chunk_size: NonZeroUsize) -> PyObjectStoreResult<bool> {
        match self {
            Self::Buffer(buffer) => Ok(buffer.len() > chunk_size.get()),
            Self::Pull(pull_source) => pull_source.use_multipart(chunk_size),
            // We always use multipart uploads for push-based sources because we have no way of
            // knowing how large they'll be and we don't want to buffer them into memory.
            Self::SyncPush(_) | Self::AsyncPush(_) => Ok(true),
        }
    }

    async fn read_all(&mut self) -> PyObjectStoreResult<PutPayload> {
        match self {
            Self::Buffer(buffer) => Ok(buffer.clone().into()),
            Self::Pull(pull_source) => pull_source.read_all(),
            Self::SyncPush(push_source) => push_source.read_all(),
            Self::AsyncPush(push_source) => push_source.read_all().await,
        }
    }
}

impl<'py> FromPyObject<'_, 'py> for PutInput {
    type Error = PyErr;

    fn extract(obj: Borrowed<'_, 'py, PyAny>) -> Result<Self, Self::Error> {
        let py = obj.py();
        if let Ok(path) = obj.extract::<PathBuf>() {
            Ok(Self::Pull(PullSource::File(File::open(path)?)))
        } else if let Ok(buffer) = obj.extract::<PyBytes>() {
            Ok(Self::Buffer(buffer.into_inner()))
        }
        // Check for file-like object
        else if obj.hasattr(intern!(py, "read"))? && obj.hasattr(intern!(py, "seek"))? {
            Ok(Self::Pull(PullSource::FileLike(obj.extract()?)))
        }
        // Ensure we check _first_ for an async generator before a sync one
        else if obj.hasattr(intern!(py, "__aiter__"))? {
            Ok(Self::AsyncPush(AsyncPushSource::AsyncIterator(
                obj.call_method0(intern!(py, "__aiter__"))?.unbind(),
            )))
        } else if obj.hasattr(intern!(py, "__anext__"))? {
            Ok(Self::AsyncPush(AsyncPushSource::AsyncIterator(
                obj.as_unbound().clone_ref(py),
            )))
        } else if obj.hasattr(intern!(py, "__iter__"))? {
            Ok(Self::SyncPush(SyncPushSource::Iterator(
                obj.call_method0(intern!(py, "__iter__"))?.unbind(),
            )))
        } else if obj.hasattr(intern!(py, "__next__"))? {
            Ok(Self::SyncPush(SyncPushSource::Iterator(
                obj.as_unbound().clone_ref(py),
            )))
        } else {
            Err(PyValueError::new_err("Unexpected input for PutInput"))
        }
    }
}

pub(crate) struct PyPutResult(PutResult);

impl<'py> IntoPyObject<'py> for PyPutResult {
    type Target = PyDict;
    type Output = Bound<'py, PyDict>;
    type Error = PyErr;

    fn into_pyobject(self, py: Python<'py>) -> Result<Self::Output, Self::Error> {
        let mut dict = IndexMap::with_capacity(2);
        dict.insert("e_tag", self.0.e_tag.into_bound_py_any(py)?);
        dict.insert("version", self.0.version.into_bound_py_any(py)?);
        dict.into_pyobject(py)
    }
}

#[pyfunction]
#[pyo3(signature = (store, path, file, *, attributes=None, tags=None, mode=None, use_multipart=None, chunk_size=NonZeroUsize::new(5 * 1024 * 1024).unwrap(), max_concurrency=12))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn put(
    py: Python,
    store: PyObjectStore,
    path: PyPath,
    mut file: PutInput,
    attributes: Option<PyAttributes>,
    tags: Option<PyTagSet>,
    mode: Option<PyPutMode>,
    use_multipart: Option<bool>,
    chunk_size: NonZeroUsize,
    max_concurrency: usize,
) -> PyObjectStoreResult<PyPutResult> {
    if matches!(file, PutInput::AsyncPush(_)) {
        return Err(
            PyValueError::new_err("Async input not allowed in 'put'. Use 'put_async'.").into(),
        );
    }

    let mut use_multipart = if let Some(use_multipart) = use_multipart {
        use_multipart
    } else {
        file.use_multipart(chunk_size)?
    };

    // If mode is provided and not Overwrite, force a non-multipart put
    if let Some(mode) = &mode {
        if !matches!(mode.0, PutMode::Overwrite) {
            use_multipart = false;
        }
    }

    let runtime = get_runtime();
    py.detach(|| {
        if use_multipart {
            runtime.block_on(put_multipart_inner(
                store.into_inner(),
                path.as_ref(),
                file,
                chunk_size,
                max_concurrency,
                attributes,
                tags,
            ))
        } else {
            runtime.block_on(put_inner(
                store.into_inner(),
                path.as_ref(),
                file,
                attributes,
                tags,
                mode,
            ))
        }
    })
}

#[pyfunction]
#[pyo3(signature = (store, path, file, *, attributes=None, tags=None, mode=None, use_multipart=None, chunk_size=NonZeroUsize::new(5 * 1024 * 1024).unwrap(), max_concurrency=12))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn put_async(
    py: Python,
    store: PyObjectStore,
    path: PyPath,
    mut file: PutInput,
    attributes: Option<PyAttributes>,
    tags: Option<PyTagSet>,
    mode: Option<PyPutMode>,
    use_multipart: Option<bool>,
    chunk_size: NonZeroUsize,
    max_concurrency: usize,
) -> PyResult<Bound<PyAny>> {
    let mut use_multipart = if let Some(use_multipart) = use_multipart {
        use_multipart
    } else {
        file.use_multipart(chunk_size)?
    };

    // If mode is provided and not Overwrite, force a non-multipart put
    if let Some(mode) = &mode {
        if !matches!(mode.0, PutMode::Overwrite) {
            use_multipart = false;
        }
    }

    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        let result = if use_multipart {
            put_multipart_inner(
                store.into_inner(),
                path.as_ref(),
                file,
                chunk_size,
                max_concurrency,
                attributes,
                tags,
            )
            .await?
        } else {
            put_inner(
                store.into_inner(),
                path.as_ref(),
                file,
                attributes,
                tags,
                mode,
            )
            .await?
        };
        Ok(result)
    })
}

async fn put_inner(
    store: Arc<dyn ObjectStore>,
    path: &Path,
    mut reader: PutInput,
    attributes: Option<PyAttributes>,
    tags: Option<PyTagSet>,
    mode: Option<PyPutMode>,
) -> PyObjectStoreResult<PyPutResult> {
    let mut opts = PutOptions::default();

    if let Some(attributes) = attributes {
        opts.attributes = attributes.into_inner();
    }
    if let Some(tags) = tags {
        opts.tags = tags.into_inner();
    }
    if let Some(mode) = mode {
        opts.mode = mode.0;
    }

    let payload = reader.read_all().await?;
    Ok(PyPutResult(store.put_opts(path, payload, opts).await?))
}

async fn put_multipart_inner(
    store: Arc<dyn ObjectStore>,
    path: &Path,
    reader: PutInput,
    chunk_size: NonZeroUsize,
    max_concurrency: usize,
    attributes: Option<PyAttributes>,
    tags: Option<PyTagSet>,
) -> PyObjectStoreResult<PyPutResult> {
    let mut opts = PutMultipartOptions::default();

    if let Some(attributes) = attributes {
        opts.attributes = attributes.into_inner();
    }
    if let Some(tags) = tags {
        opts.tags = tags.into_inner();
    }

    let upload = store.put_multipart_opts(path, opts).await?;
    let mut writer = WriteMultipart::new_with_chunk_size(upload, chunk_size.get());

    // Make sure to call abort if the multipart upload failed for any reason
    match write_multipart(&mut writer, reader, chunk_size, max_concurrency).await {
        Ok(()) => Ok(PyPutResult(writer.finish().await?)),
        Err(err) => {
            writer.abort().await?;
            Err(err)
        }
    }
}

async fn write_multipart(
    writer: &mut WriteMultipart,
    reader: PutInput,
    chunk_size: NonZeroUsize,
    max_concurrency: usize,
) -> PyObjectStoreResult<()> {
    match reader {
        PutInput::Buffer(buffer) => {
            let mut offset = 0;
            while offset < buffer.len() {
                let end = (offset + chunk_size.get()).min(buffer.len());
                writer.wait_for_capacity(max_concurrency).await?;
                writer.put(buffer.slice(offset..end));
                offset = end;
            }
        }
        PutInput::Pull(mut pull_reader) => {
            for chunk in pull_reader.chunks(chunk_size.get()) {
                writer.wait_for_capacity(max_concurrency).await?;
                writer.put(chunk?);
            }
        }
        PutInput::SyncPush(push_reader) => {
            for buf in push_reader {
                writer.wait_for_capacity(max_concurrency).await?;
                writer.put(buf?);
            }
        }
        PutInput::AsyncPush(mut push_reader) => {
            // Note: I believe that only one __anext__ call can happen at a time
            while let Some(buf) = push_reader.next_chunk().await? {
                writer.wait_for_capacity(max_concurrency).await?;
                writer.put(buf);
            }
        }
    }

    Ok(())
}
