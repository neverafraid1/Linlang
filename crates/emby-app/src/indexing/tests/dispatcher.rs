use super::*;
use crate::indexing::{
    ServerScanHandle, queue_incremental_scan_request, queue_scan_request, take_scan_request,
};
use std::time::Duration;

#[tokio::test]
async fn scheduled_refresh_waits_for_actual_scan_completion() -> anyhow::Result<()> {
    use crate::tasks::ScanHandle;
    use anyhow::Context;

    let handle = ServerScanHandle {
        pending: Arc::default(),
        notify: Arc::default(),
    };
    for outcome in [Some(Ok(())), Some(Err("scan failed".to_string())), None] {
        let (cancel, cancel_rx) = watch::channel(false);
        let mut refresh = handle.refresh_library(cancel_rx);
        assert!(futures_util::poll!(&mut refresh).is_pending());
        tokio::time::timeout(Duration::from_secs(1), handle.notify.notified()).await?;
        let request = take_scan_request(&handle.pending)
            .await
            .context("refresh was not queued")?;
        assert_eq!(request.library_id, None);
        let scheduled = request.refresh.context("missing scheduled scan")?;
        cancel.send_replace(true);
        assert!(*scheduled.cancel_rx.borrow());
        assert!(futures_util::poll!(&mut refresh).is_pending());

        let expected = match outcome {
            Some(result) => {
                assert!(scheduled.completion.send(result.clone()).is_ok());
                result
            }
            None => {
                drop(scheduled.completion);
                Err("Library scan worker stopped".to_string())
            }
        };
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), refresh).await?,
            expected
        );
    }
    Ok(())
}

#[tokio::test]
async fn cancelled_global_refresh_still_scans_coalesced_filesystem_work()
-> Result<(), Box<dyn std::error::Error>> {
    for cancel_first in [true, false] {
        let pending = tokio::sync::Mutex::new(PendingScanQueue::new());
        let (cancel, cancel_rx) = watch::channel(false);
        let (completion, receiver) = oneshot::channel();
        let mut receiver = Some(receiver);
        let refresh = ScheduledRefresh {
            cancel_rx,
            completion,
        };
        queue_scan_request(&pending, None, Some(refresh)).await;
        if cancel_first {
            cancel.send_replace(true);
            drop(receiver.take());
        }
        let path = PathBuf::from("/media/new.mkv");
        queue_incremental_scan_request(&pending, 7, path).await;
        cancel.send_replace(true);
        drop(receiver);

        let request = take_scan_request(&pending)
            .await
            .ok_or("missing scan request")?;
        assert_eq!(request.refresh.is_none(), cancel_first);
        assert!(request.library_id.is_none() && request.incremental_paths.is_none());
        let mut scanned = false;
        let flag = &mut scanned;
        let result = dispatch_scan(
            request.refresh,
            request.has_non_scheduled_work,
            |rx| async move {
                assert!(rx.is_none());
                *flag = true;
                Ok(LibraryScanOutcome::Complete)
            },
        )
        .await;
        assert!(result.is_ok() && scanned);
        assert!(take_scan_request(&pending).await.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn cancelled_exclusive_refresh_never_polls_the_scan() {
    let (completion, receiver) = oneshot::channel();
    let refresh = ScheduledRefresh {
        cancel_rx: watch::channel(false).1,
        completion,
    };
    drop(receiver);
    let result = dispatch_scan(Some(refresh), false, |_| async {
        panic!("exclusive refresh was already cancelled")
    })
    .await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn dispatch_scan_never_drops_in_flight_scan_when_completion_closes_mid_execution()
-> anyhow::Result<()> {
    let (_cancel_tx, cancel_rx) = watch::channel(false);
    let (completion, receiver) = oneshot::channel();
    let (started_tx, started_rx) = oneshot::channel();
    let (allow_finish_tx, allow_finish_rx) = oneshot::channel();
    let (finished_tx, finished_rx) = oneshot::channel();

    let refresh = ScheduledRefresh {
        cancel_rx,
        completion,
    };
    let mut task = std::pin::pin!(dispatch_scan(Some(refresh), false, |_| async move {
        let _ = started_tx.send(());
        let _ = allow_finish_rx.await;
        let _ = finished_tx.send(());
        Ok(LibraryScanOutcome::Complete)
    }));

    // Poll once to start executing `run`, then drop the caller's completion receiver.
    assert!(futures_util::poll!(&mut task).is_pending());
    started_rx.await?;
    drop(receiver);

    // Even after completion.closed() fires, dispatch_scan MUST stay Pending and
    // finish driving the in-flight scan to completion instead of dropping it.
    assert!(futures_util::poll!(&mut task).is_pending());
    assert!(allow_finish_tx.send(()).is_ok());
    assert_eq!(task.await, Ok(()));
    assert!(finished_rx.await.is_ok());
    Ok(())
}

#[tokio::test]
async fn scheduled_refresh_reports_catalog_outcomes_through_the_handle() -> anyhow::Result<()> {
    use crate::tasks::ScanHandle;
    let handle = ServerScanHandle {
        pending: Arc::default(),
        notify: Arc::default(),
    };
    for (outcome, reason) in [
        (LibraryScanOutcome::from_catalog(0, true, false, true), None),
        (
            LibraryScanOutcome::from_catalog(1, true, false, false),
            Some("traversal"),
        ),
        (
            LibraryScanOutcome::from_catalog(0, false, false, false),
            Some("settings unavailable"),
        ),
        (
            LibraryScanOutcome::from_catalog(0, true, false, false),
            Some("reconciliation blocked"),
        ),
        (LibraryScanOutcome::Cancelled, None),
    ] {
        let (_cancel, rx) = watch::channel(false);
        let mut task = handle.refresh_library(rx);
        assert!(futures_util::poll!(&mut task).is_pending());
        let request = take_scan_request(&handle.pending)
            .await
            .ok_or_else(|| anyhow::anyhow!("scheduled refresh missing"))?;
        let result = dispatch_scan(request.refresh, false, |_| async move { Ok(outcome) }).await;
        assert_eq!(task.await, result);
        match reason {
            None => assert!(result.is_ok()),
            Some(reason) => assert!(result.is_err_and(|message| message.contains(reason))),
        }
    }
    Ok(())
}

#[tokio::test]
async fn cancellation_during_traversal_suppresses_scheduled_failure() -> anyhow::Result<()> {
    let (cancel, cancel_rx) = watch::channel(false);
    let (completion, result) = oneshot::channel();
    let refresh = ScheduledRefresh {
        cancel_rx,
        completion,
    };
    let dispatched = dispatch_scan(Some(refresh), false, |_| async move {
        cancel.send_replace(true);
        Ok(LibraryScanOutcome::Incomplete(
            "interrupted traversal".into(),
        ))
    })
    .await;
    assert_eq!(dispatched, Ok(()));
    assert_eq!(result.await?, Ok(()));
    Ok(())
}
