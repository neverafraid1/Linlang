use super::*;

/// Streams Emby pages through a bounded `cap = 1` channel so network fetches
/// for page `N + 1` overlap with processing page `N` while keeping memory
/// strictly bounded.
pub fn spawn_source_page_stream(
    source: SourceEmby,
    library_item_id: String,
    library_name: String,
    include_types: &'static str,
    mut cancel_rx: ImportCancellation,
) -> tokio::sync::mpsc::Receiver<Result<SourcePage, String>> {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    tokio::spawn(async move {
        let mut cursor = SourcePageCursor::new(format!("library {library_name} items"));
        loop {
            // Reserve before the HTTP call, including the very first page.
            let Some(Ok(slot)) = until_cancelled(&mut cancel_rx, tx.clone().reserve_owned()).await
            else {
                break;
            };
            let query =
                cursor.next(|start| source.item_page(&library_item_id, include_types, start));
            let result = tokio::select! {
                biased;
                _ = tx.closed() => break,
                _ = wait_cancelled(&mut cancel_rx) => break,
                page = query => page,
            };
            match result {
                Ok(Some(page)) => {
                    let done = page.done;
                    slot.send(Ok(page));
                    if done {
                        break;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    tracing::warn!(library = %library_name, include_types, %error, "Cannot read Emby item page");
                    slot.send(Err(format!(
                        "媒体库 {library_name} 的条目列表读取失败：{error}"
                    )));
                    break;
                }
            }
        }
    });
    rx
}

/// Bounded producer-consumer worker pool backed by `buffer_unordered` so
/// artwork downloads stream concurrently alongside metadata writes without
/// unbounded memory growth or channel deadlocks.
pub struct BoundedStreamPipeline<J, R> {
    job_tx: Option<tokio::sync::mpsc::Sender<J>>,
    done_rx: tokio::sync::mpsc::Receiver<R>,
    worker_handle: Option<tokio::task::JoinHandle<()>>,
}

impl<J, R> BoundedStreamPipeline<J, R>
where
    J: Send + 'static,
    R: Send + 'static,
{
    pub fn spawn<F, Fut>(concurrency: usize, buffer: usize, worker: F) -> Self
    where
        F: Fn(J) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = R> + Send + 'static,
    {
        let (buffer, concurrency) = (buffer.max(1), concurrency.max(1));
        let (job_tx, job_rx) = tokio::sync::mpsc::channel::<J>(buffer);
        // The producer drains results before submitting each item. Capacity for
        // every queued and running input keeps either side free to make progress.
        let (done_tx, done_rx) = tokio::sync::mpsc::channel::<R>(buffer + concurrency);
        let worker = Arc::new(worker);
        let worker_handle = crate::runtime::spawn_job(async move {
            let stream = futures_util::stream::unfold(job_rx, |mut rx| async move {
                rx.recv().await.map(|job| (job, rx))
            })
            .map(|job| {
                let worker = Arc::clone(&worker);
                async move { worker(job).await }
            })
            .buffer_unordered(concurrency);
            tokio::pin!(stream);
            while let Some(result) = stream.next().await {
                if done_tx.send(result).await.is_err() {
                    break;
                }
            }
        });
        Self {
            job_tx: Some(job_tx),
            done_rx,
            worker_handle: Some(worker_handle),
        }
    }

    pub async fn send(&self, job: J) -> Result<(), J> {
        match &self.job_tx {
            Some(tx) => tx.send(job).await.map_err(|error| error.0),
            None => Err(job),
        }
    }

    pub fn try_recv(&mut self) -> Option<R> {
        self.done_rx.try_recv().ok()
    }

    pub(super) fn close_inputs(&mut self) {
        self.job_tx.take();
    }

    pub(super) async fn recv(&mut self) -> Option<R> {
        self.done_rx.recv().await
    }

    pub(super) async fn join(&mut self) -> Result<(), tokio::task::JoinError> {
        self.job_tx.take();
        if let Some(handle) = self.worker_handle.take() {
            handle.await?;
        }
        Ok(())
    }
}

impl<J, R> Drop for BoundedStreamPipeline<J, R> {
    fn drop(&mut self) {
        self.job_tx.take();
        if let Some(handle) = self.worker_handle.take() {
            handle.abort();
        }
    }
}
