use super::*;
use crate::{
    api::schema::{AgentStartParams, AgentStartReceiptParams},
    config::Config,
    persist::launch_receipts::LaunchReceiptStore,
    terminal::TerminalRuntime,
    workspace::Workspace,
};
use std::{path::PathBuf, sync::mpsc::Receiver, time::Duration};

struct Fixture {
    app: App,
    root: PathBuf,
    params: AgentStartOnceParams,
    writes: tokio::sync::mpsc::Receiver<bytes::Bytes>,
}
impl Fixture {
    fn new(capacity: usize) -> Self {
        let root = std::env::temp_dir().join(format!(
            "herdr-launch-api-{}-{}",
            std::process::id(),
            crate::terminal::TerminalId::alloc()
        ));
        let (_tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let mut app = App::new(
            &Config::default(),
            crate::app::AppPolicy::TEST,
            None,
            rx,
            crate::api::EventHub::default(),
        );
        app.launch_receipts = LaunchReceiptStore::new(root.join("receipts"));
        app.state.workspaces = vec![Workspace::test_new("launch")];
        app.state.ensure_test_terminals();
        let pane = app.state.workspaces[0].tabs[0].root_pane;
        let terminal = app.state.workspaces[0].terminal_id(pane).unwrap().clone();
        let (runtime, writes) = TerminalRuntime::test_with_channel_capacity(80, 24, capacity);
        app.terminal_runtimes.insert(terminal.clone(), runtime);
        let (ledger_id, _) = app.launch_receipts.lookup(None, None).unwrap();
        let params = AgentStartOnceParams {
            ledger_id,
            attempt_id: "op-7/launch/1".into(),
            terminal_id: terminal.to_string(),
            start: AgentStartParams {
                name: "reviewer".into(),
                kind: "claude".into(),
                pane_id: app.public_pane_id(0, pane).unwrap(),
                args: vec!["asymmetric argument".into()],
                timeout_ms: Some(30_000),
            },
        };
        Self {
            app,
            root,
            params,
            writes,
        }
    }
    fn submit(&mut self) -> Receiver<String> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.app.handle_deferred_launch_request(
            Request {
                id: "submit".into(),
                method: Method::AgentStartOnce(self.params.clone()),
            },
            tx,
        );
        rx
    }
    async fn intent_event(&mut self) -> AppEvent {
        tokio::time::timeout(Duration::from_secs(5), self.app.event_rx.recv())
            .await
            .unwrap()
            .unwrap()
    }
    async fn complete(&mut self, rx: Receiver<String>) -> serde_json::Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Ok(value) = rx.try_recv() {
                return serde_json::from_str(&value).unwrap();
            }
            assert!(tokio::time::Instant::now() < deadline, "response stalled");
            tokio::select! {
                event = self.app.event_rx.recv() => {
                    self.app.handle_internal_event(event.unwrap());
                }
                _ = tokio::time::sleep(Duration::from_millis(1)) => {}
            }
        }
    }
    fn lookup(&mut self) -> serde_json::Value {
        let (tx, rx) = std::sync::mpsc::channel();
        self.app.handle_deferred_launch_request(
            Request {
                id: "query".into(),
                method: Method::AgentStartReceipt(AgentStartReceiptParams {
                    ledger_id: Some(self.params.ledger_id.clone()),
                    attempt_id: Some(self.params.attempt_id.clone()),
                }),
            },
            tx,
        );
        response(rx)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
fn response(rx: Receiver<String>) -> serde_json::Value {
    serde_json::from_str(&rx.recv_timeout(Duration::from_secs(5)).unwrap()).unwrap()
}

async fn invalid_storage_before_launch_admission(fault: &str) {
    let mut f = Fixture::new(2);
    let rx = f.submit();
    let event = f.intent_event().await;
    let path = f.root.join("receipts/ledger.json");
    match fault {
        "missing" => std::fs::remove_file(&path).unwrap(),
        "corrupt" => std::fs::write(&path, b"{truncated").unwrap(),
        "replaced" => {
            let replacement = LaunchReceiptStore::new(f.root.join("replacement"));
            replacement.lookup(None, None).unwrap();
            std::fs::copy(f.root.join("replacement/ledger.json"), &path).unwrap();
        }
        _ => std::fs::remove_file(f.root.join("receipts/lock")).unwrap(),
    }
    let before = std::fs::read(&path).ok();
    f.app.handle_internal_event(event);
    let result = f.complete(rx).await;
    assert!(
        f.writes.try_recv().is_err(),
        "{fault}: invalid storage must not admit"
    );
    assert_ne!(
        result["result"]["receipt"]["submission"],
        "rejected_before_enqueue"
    );
    assert_ne!(result["result"]["receipt"]["submission"], "queue_admitted");
    assert_eq!(std::fs::read(&path).ok(), before, "no storage recreation");
    if fault == "missing_lock" {
        assert!(!f.root.join("receipts/lock").exists());
    }
}

#[tokio::test]
async fn launch_missing_storage_before_admission_never_enqueues() {
    invalid_storage_before_launch_admission("missing").await;
}
#[tokio::test]
async fn launch_corrupt_storage_before_admission_never_enqueues() {
    invalid_storage_before_launch_admission("corrupt").await;
}
#[tokio::test]
async fn launch_replaced_storage_before_admission_never_enqueues() {
    invalid_storage_before_launch_admission("replaced").await;
}
#[tokio::test]
async fn launch_missing_lock_before_admission_never_enqueues() {
    invalid_storage_before_launch_admission("missing_lock").await;
}

#[cfg(unix)]
#[tokio::test]
async fn launch_non_unicode_cwd_binds_losslessly_and_detects_path_changes() {
    use std::{ffi::OsString, os::unix::ffi::OsStringExt};
    for changed in [false, true] {
        let mut f = Fixture::new(2);
        let terminal_id = f.app.state.workspaces[0]
            .terminal_id(f.app.state.workspaces[0].tabs[0].root_pane)
            .unwrap()
            .clone();
        let cwd = PathBuf::from(OsString::from_vec(b"/fake-cwd-\xff".to_vec()));
        let other = PathBuf::from(OsString::from_vec(b"/fake-cwd-\xfe".to_vec()));
        // Both paths have the same lossy text: replacement characters must not alias them.
        assert_eq!(cwd.to_string_lossy(), other.to_string_lossy());
        f.app
            .terminal_runtimes
            .get(&terminal_id)
            .unwrap()
            .test_set_cwd(cwd);
        let rx = f.submit();
        let event = f.intent_event().await;
        let binding = f.lookup()["result"]["receipt"]["binding"].clone();
        assert!(binding["placement_digest"]
            .as_str()
            .is_some_and(|digest| !digest.is_empty()));
        if changed {
            f.app
                .terminal_runtimes
                .get(&terminal_id)
                .unwrap()
                .test_set_cwd(other);
        }
        f.app.handle_internal_event(event);
        let result = f.complete(rx).await;
        if changed {
            assert_eq!(
                result["result"]["receipt"]["submission"],
                "rejected_before_enqueue"
            );
            assert!(f.writes.try_recv().is_err());
        } else {
            assert_eq!(result["result"]["receipt"]["submission"], "queue_admitted");
            assert_eq!(result["result"]["receipt"]["binding"], binding);
            assert_eq!(
                f.writes.try_recv().unwrap().as_ref(),
                b"claude 'asymmetric argument'\r"
            );
        }
    }
}

#[tokio::test]
async fn launch_receipt_survives_lost_reply_cleanup_and_duplicate_requests() {
    let mut f = Fixture::new(8);
    let original_rx = f.submit();
    let event = f.intent_event().await;
    assert!(
        f.writes.try_recv().is_err(),
        "durable intent precedes queue insertion"
    );
    assert_eq!(
        f.lookup()["result"]["receipt"]["submission"],
        "intent_durable"
    );
    let duplicates: Vec<_> = (0..8).map(|_| f.submit()).collect();
    for rx in duplicates {
        assert_eq!(
            response(rx)["result"]["receipt"]["submission"],
            "intent_durable"
        );
    }
    drop(original_rx); // lost original transport, not a cancellation or a resend
    f.app.handle_internal_event(event);
    let admission = f.intent_event().await;
    f.app.handle_internal_event(admission);
    // Wait through the recorder using lookup, not another launch.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while f.lookup()["result"]["receipt"]["submission"] != "queue_admitted" {
        assert!(std::time::Instant::now() < deadline);
        tokio::task::yield_now().await;
    }
    let mut queue_count = 0;
    let mut fake_effects = 0;
    while let Ok(bytes) = f.writes.try_recv() {
        queue_count += 1;
        if bytes.as_ref() == b"claude 'asymmetric argument'\r" {
            fake_effects += 1;
        }
    }
    assert_eq!((queue_count, fake_effects), (1, 1));
    f.app
        .state
        .terminals
        .get_mut(f.params.terminal_id.as_str())
        .unwrap()
        .clear_agent_name();
    f.app.launch_instance = "restart-with-no-runnable-queue".into();
    let duplicate = response(f.submit());
    assert_eq!(
        duplicate["result"]["receipt"]["submission"],
        "queue_admitted"
    );
    assert!(f.writes.try_recv().is_err());
    assert_eq!(
        f.lookup()["result"]["receipt"],
        duplicate["result"]["receipt"]
    );
}

#[tokio::test]
async fn launch_revalidates_runtime_and_distinguishes_queue_refusal() {
    for fault in 0..3 {
        let mut f = Fixture::new(1);
        let rx = f.submit();
        let event = f.intent_event().await;
        f.app.handle_internal_event(event);
        // Mutate after the worker has validated storage and offered admission.
        let event = f.intent_event().await;
        let mut replacement_writes = None;
        match fault {
            0 => {
                let (runtime, writes) = TerminalRuntime::test_with_channel(80, 24);
                let terminal = f.app.state.workspaces[0]
                    .terminal_id(f.app.state.workspaces[0].tabs[0].root_pane)
                    .unwrap()
                    .clone();
                f.app.terminal_runtimes.insert(terminal, runtime);
                replacement_writes = Some(writes);
            }
            1 => {
                let terminal = f.app.state.workspaces[0]
                    .terminal_id(f.app.state.workspaces[0].tabs[0].root_pane)
                    .unwrap();
                let runtime = f.app.terminal_runtimes.get(terminal).unwrap();
                runtime
                    .try_send_bytes(bytes::Bytes::from_static(b"unrelated human input"))
                    .unwrap();
            }
            _ => f.writes.close(),
        }
        f.app.handle_internal_event(event);
        let result = f.complete(rx).await;
        assert_eq!(
            result["result"]["receipt"]["submission"], "rejected_before_enqueue",
            "{result}"
        );
        if fault == 1 {
            assert_eq!(
                f.writes.try_recv().unwrap().as_ref(),
                b"unrelated human input"
            );
        }
        assert!(f.writes.try_recv().is_err());
        if let Some(mut writes) = replacement_writes {
            assert!(writes.try_recv().is_err());
        }
        assert_eq!(
            response(f.submit())["result"]["receipt"],
            result["result"]["receipt"]
        );
    }
}

#[tokio::test]
async fn launch_abandoned_admission_releases_lock_without_later_dispatch() {
    for closed_channel in [false, true] {
        let mut f = Fixture::new(2);
        let rx = f.submit();
        let intent = f.intent_event().await;
        if closed_channel {
            f.app.event_rx.close();
            f.app.handle_internal_event(intent);
        } else {
            f.app.handle_internal_event(intent);
            drop(f.intent_event().await);
        }
        let result = response(rx);
        assert_eq!(result["result"]["receipt"]["submission"], "intent_durable");
        assert!(result["result"]["persistence_error"].is_string());
        assert_eq!(
            f.lookup()["result"]["receipt"]["submission"],
            "intent_durable"
        );
        assert_eq!(
            response(f.submit())["result"]["receipt"]["submission"],
            "intent_durable"
        );
        assert!(f.writes.try_recv().is_err());
    }
}

#[tokio::test]
async fn launch_retired_owner_cannot_dispatch_a_stale_app_event() {
    let mut f = Fixture::new(2);
    let rx = f.submit();
    let AppEvent::AgentStartIntentReady {
        params, receipt, ..
    } = f.intent_event().await
    else {
        panic!("expected original intent");
    };
    let (owner, admission, completed) = LaunchAdmission::channel();
    drop(owner);
    f.app
        .handle_internal_event(AppEvent::AgentStartAdmissionReady {
            params,
            receipt,
            admission,
        });
    assert!(completed.recv().is_err());
    drop(rx);
    assert!(f.writes.try_recv().is_err());
    assert_eq!(
        f.lookup()["result"]["receipt"]["submission"],
        "intent_durable"
    );
    assert_eq!(
        response(f.submit())["result"]["receipt"]["submission"],
        "intent_durable"
    );
}

#[tokio::test]
async fn launch_external_storage_loss_after_validation_preserves_live_queue_fact() {
    for corrupt in [false, true] {
        let mut f = Fixture::new(2);
        let rx = f.submit();
        let intent = f.intent_event().await;
        f.app.handle_internal_event(intent);
        let admission = f.intent_event().await;
        // External mutation after locked validation is outside participating
        // operations' serialization. It may race enqueue, never permit replay.
        let path = f.root.join("receipts/ledger.json");
        if corrupt {
            std::fs::write(&path, b"{external-truncation").unwrap();
        } else {
            std::fs::remove_file(&path).unwrap();
        }
        let before = std::fs::read(&path).ok();
        f.app.handle_internal_event(admission);
        let result = response(rx);
        assert_eq!(
            result["result"]["receipt"]["attempt_id"],
            f.params.attempt_id
        );
        assert_eq!(result["result"]["receipt"]["submission"], "queue_admitted");
        assert!(result["result"]["persistence_error"].is_string());
        assert_eq!(
            f.writes.try_recv().unwrap().as_ref(),
            b"claude 'asymmetric argument'\r"
        );
        assert_eq!(f.lookup()["error"]["code"], "launch_receipt_unavailable");
        assert_eq!(
            response(f.submit())["error"]["code"],
            "launch_receipt_unavailable"
        );
        assert_eq!(std::fs::read(&path).ok(), before);
        assert!(f.writes.try_recv().is_err());
    }
}

#[tokio::test]
async fn launch_progress_storage_failure_retains_live_queue_evidence_and_durable_unknown() {
    let mut f = Fixture::new(2);
    let rx = f.submit();
    let event = f.intent_event().await;
    let obstacle = f.root.join("receipts/ledger.json.tmp");
    std::fs::create_dir(&obstacle).unwrap();
    f.app.handle_internal_event(event);
    let result = f.complete(rx).await;
    assert_eq!(result["result"]["receipt"]["submission"], "queue_admitted");
    assert!(result["result"]["persistence_error"].is_string());
    assert_eq!(
        f.lookup()["result"]["receipt"]["submission"],
        "intent_durable"
    );
    assert_eq!(
        f.writes.try_recv().unwrap().as_ref(),
        b"claude 'asymmetric argument'\r"
    );
    std::fs::remove_dir(obstacle).unwrap();
    assert_eq!(
        response(f.submit())["result"]["receipt"]["submission"],
        "intent_durable"
    );
    assert!(f.writes.try_recv().is_err());
}

#[tokio::test]
async fn launch_crash_at_durable_barrier_never_replays_and_conflicts_do_not_enqueue() {
    let mut f = Fixture::new(2);
    let rx = f.submit();
    let event = f.intent_event().await;
    drop(event);
    drop(rx); // crash before continuation, no queue
    f.app.launch_receipts = LaunchReceiptStore::new(f.root.join("receipts"));
    assert_eq!(
        response(f.submit())["result"]["receipt"]["submission"],
        "intent_durable"
    );
    f.params.start.args.push("changed".into());
    assert_eq!(
        response(f.submit())["error"]["code"],
        "launch_receipt_unavailable"
    );
    assert!(f.writes.try_recv().is_err());
}

#[tokio::test]
async fn launch_durability_failures_at_each_save_barrier_prevent_enqueue() {
    use crate::persist::launch_receipts::SaveFault;
    for fault in [
        SaveFault::FileSync,
        SaveFault::Replace,
        SaveFault::DirectorySync,
    ] {
        let mut f = Fixture::new(2);
        f.app.launch_receipts = f.app.launch_receipts.clone().with_save_fault(fault);
        let result = response(f.submit());
        assert_eq!(result["error"]["code"], "launch_receipt_unavailable");
        assert!(
            f.app.event_rx.try_recv().is_err(),
            "no dispatch continuation on failed durability"
        );
        assert!(f.writes.try_recv().is_err());
        if fault == SaveFault::DirectorySync {
            // Rename may have survived. Recovery must retain that intent and
            // must not infer whether a crash happened before or after send.
            f.app.launch_receipts = LaunchReceiptStore::new(f.root.join("receipts"));
            assert_eq!(
                response(f.submit())["result"]["receipt"]["submission"],
                "intent_durable"
            );
            assert!(f.writes.try_recv().is_err());
        }
    }
}
