use std::fmt::{Debug, Display, Formatter};
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};
use pyo3::prelude::*;
use pyo3_async_runtimes::TaskLocals;

/// A store wrapper for async writes whose multipart part uploads keep the caller's Python
/// task locals.
///
/// [`object_store::WriteMultipart`] spawns each part upload as its own tokio task, and spawned
/// tasks don't inherit the task locals set by `future_into_py`. Without them, an async
/// credential provider that needs a refresh during a part upload can't find the event loop.
#[derive(Debug)]
pub(crate) struct TaskLocalsStore(pub(crate) Arc<dyn ObjectStore>);

impl Display for TaskLocalsStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.0, f)
    }
}

#[async_trait]
impl ObjectStore for TaskLocalsStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let upload = self.0.put_multipart_opts(location, opts).await?;
        // Called from within the `future_into_py` task, so this returns its task locals.
        match Python::attach(pyo3_async_runtimes::tokio::get_current_locals) {
            Ok(locals) => Ok(Box::new(TaskLocalsUpload { upload, locals })),
            Err(_) => Ok(upload),
        }
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.0.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.0.copy_opts(from, to, options).await
    }
}

struct TaskLocalsUpload {
    upload: Box<dyn MultipartUpload>,
    locals: TaskLocals,
}

impl Debug for TaskLocalsUpload {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Debug::fmt(&self.upload, f)
    }
}

#[async_trait]
impl MultipartUpload for TaskLocalsUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        Box::pin(pyo3_async_runtimes::tokio::scope(
            self.locals.clone(),
            self.upload.put_part(data),
        ))
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.upload.complete().await
    }

    async fn abort(&mut self) -> Result<()> {
        self.upload.abort().await
    }
}
