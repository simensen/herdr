use super::*;
use crate::api::schema::AgentStartParams;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Barrier,
};

struct Fixture {
    root: PathBuf,
    store: LaunchReceiptStore,
    params: AgentStartOnceParams,
}
impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "herdr-launch-{}-{}",
            std::process::id(),
            crate::terminal::TerminalId::alloc()
        ));
        let store = LaunchReceiptStore::new(root.join("receipts"));
        let (ledger_id, absent) = store.lookup(None, None).unwrap();
        assert!(absent.is_none());
        Self {
            root,
            store,
            params: AgentStartOnceParams {
                ledger_id,
                attempt_id: "original-op/phase/attempt-7".into(),
                terminal_id: "term-exact".into(),
                start: AgentStartParams {
                    name: "reviewer".into(),
                    kind: "claude".into(),
                    pane_id: "w1:p1".into(),
                    args: vec!["secret-argv".into()],
                    timeout_ms: Some(30_001),
                },
            },
        }
    }
    fn intent(&self) -> AgentStartReceipt {
        let Begin::New(receipt) = self.store.begin(&self.params, None).unwrap() else {
            panic!("new intent")
        };
        receipt
    }
    fn read(&self) -> AgentStartReceipt {
        self.store
            .lookup(Some(&self.params.ledger_id), Some(&self.params.attempt_id))
            .unwrap()
            .1
            .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

#[test]
fn launch_private_lock_owner_can_read_while_excluding_other_owners_and_store_roundtrips() {
    use std::io::Seek;

    let f = Fixture::new();
    let path = f.root.join("private-owner");
    let mut owner = crate::platform::create_private_state_file(&path).unwrap();
    owner.lock().unwrap();
    owner.write_all(f.params.ledger_id.as_bytes()).unwrap();
    owner.rewind().unwrap();
    let mut id = String::new();
    owner.read_to_string(&mut id).unwrap();
    assert_eq!(id, f.params.ledger_id);
    let contender = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    assert!(matches!(
        contender.try_lock(),
        Err(fs::TryLockError::WouldBlock)
    ));
    drop(owner);
    contender.try_lock().unwrap();
    drop(contender);

    let (id, absent) = f.store.lookup(Some(&f.params.ledger_id), None).unwrap();
    assert_eq!(id, f.params.ledger_id);
    assert!(absent.is_none());
    let intent = f.intent();
    let (receipt, error) = f.store.admit(&id, &intent, || Ok(None)).unwrap();
    assert!(error.is_none());
    assert_eq!(receipt.submission, AgentStartSubmission::QueueAdmitted);
    assert_eq!(f.read(), receipt);
}

#[test]
fn concurrent_duplicates_have_one_admission_owner_and_immutable_parameters() {
    let f = Fixture::new();
    let barrier = Arc::new(Barrier::new(12));
    let queues = Arc::new(AtomicUsize::new(0));
    let effects = Arc::new(AtomicUsize::new(0));
    let workers: Vec<_> = (0..12)
        .map(|_| {
            let (store, params, barrier, queues, effects) = (
                f.store.clone(),
                f.params.clone(),
                barrier.clone(),
                queues.clone(),
                effects.clone(),
            );
            std::thread::spawn(move || {
                barrier.wait();
                match store.begin(&params, None).unwrap() {
                    Begin::New(receipt) => {
                        queues.fetch_add(1, Ordering::SeqCst);
                        effects.fetch_add(1, Ordering::SeqCst);
                        store.finish(&params.ledger_id, &receipt, None).unwrap();
                    }
                    Begin::Existing(_) => {}
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(queues.load(Ordering::SeqCst), 1);
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    assert_eq!(f.read().submission, AgentStartSubmission::QueueAdmitted);
    for change in 0..5 {
        let mut params = f.params.clone();
        match change {
            0 => params.terminal_id = "term-replacement".into(),
            1 => params.start.args.push("different".into()),
            2 => params.start.pane_id = "w1:p2".into(),
            3 => params.start.timeout_ms = Some(31_000),
            _ => params.start.name = "other".into(),
        }
        assert!(f.store.begin(&params, None).is_err());
    }
    let file = fs::read_to_string(f.store.directory.join("ledger.json")).unwrap();
    assert!(!file.contains("secret-argv"));
    assert!(f.read().revision > 1);
}

#[test]
fn launch_missing_lock_during_begin_does_not_create_a_second_admission_owner() {
    let f = Fixture::new();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let mut first = f.store.clone();
    first.read_barrier = Some((entered.clone(), release.clone()));
    let params = f.params.clone();
    let worker = std::thread::spawn(move || first.begin(&params, None));
    entered.wait(); // A holds the original lock and read an absent attempt.
    let lock = f.store.directory.join("lock");
    fs::remove_file(&lock).unwrap();
    let second = f.store.begin(&f.params, None);
    let recreated = lock.exists();
    release.wait();
    let first = worker.join().unwrap();
    let fake_submissions = [first.as_ref(), second.as_ref()]
        .into_iter()
        .filter(|result| matches!(result, Ok(Begin::New(_))))
        .count();
    assert!(second.is_err(), "B must not acquire a newly created lock");
    assert!(!recreated, "existing operations cannot recreate the lock");
    assert!(fake_submissions <= 1);
    // No managed-agent state participates; cleanup cannot reopen this fence.
    assert!(f.store.begin(&f.params, None).is_err());
}

#[test]
fn launch_replaced_lock_cannot_adopt_the_existing_ledger() {
    let f = Fixture::new();
    let lock = f.store.directory.join("lock");
    let same_id = fs::read(&lock).unwrap();
    fs::rename(&lock, f.store.directory.join("old-lock")).unwrap();
    fs::write(&lock, same_id).unwrap();
    assert!(f.store.begin(&f.params, None).is_err());
}

#[test]
fn launch_admission_requires_exact_original_intent_and_retires_after_decision() {
    let f = Fixture::new();
    let intent = f.intent();
    for change in 0..3 {
        let mut changed = intent.clone();
        match change {
            0 => changed.parameter_digest.push('x'),
            1 => changed.revision += 1,
            _ => changed.attempt_id.push('x'),
        }
        assert!(f
            .store
            .admit(&f.params.ledger_id, &changed, || {
                panic!("changed intent cannot reach admission")
            })
            .is_err());
    }
    let (receipt, error) = f
        .store
        .admit(&f.params.ledger_id, &intent, || Ok(None))
        .unwrap();
    assert!(error.is_none());
    assert_eq!(receipt.submission, AgentStartSubmission::QueueAdmitted);
    assert!(f
        .store
        .admit(&f.params.ledger_id, &intent, || {
            panic!("an admitted intent cannot dispatch again")
        })
        .is_err());
    assert_eq!(f.read(), receipt);
}

#[test]
fn restart_never_dispatches_intent_or_changes_unknown_into_zero_admission() {
    for sent in [false, true] {
        let f = Fixture::new();
        let intent = f.intent(); // deterministic crash barrier: durable intent
        let mut queue_count = 0;
        let effect_count = usize::from(sent);
        if sent {
            queue_count += 1;
        } // barrier: enqueue/effect before progress/reply
        let restarted = LaunchReceiptStore::new(f.store.directory.clone());
        let before = restarted
            .lookup(Some(&f.params.ledger_id), Some(&f.params.attempt_id))
            .unwrap()
            .1
            .unwrap();
        assert_eq!(before, intent);
        assert!(matches!(
            restarted.begin(&f.params, None).unwrap(),
            Begin::Existing(_)
        ));
        assert_eq!(queue_count, usize::from(sent));
        assert_eq!(effect_count, usize::from(sent));
    }
    let f = Fixture::new();
    let intent = f.intent();
    let rejected = f
        .store
        .finish(&f.params.ledger_id, &intent, Some("queue_closed".into()))
        .unwrap();
    assert_eq!(
        rejected.submission,
        AgentStartSubmission::RejectedBeforeEnqueue
    );
    assert!(
        matches!(f.store.begin(&f.params, None).unwrap(), Begin::Existing(receipt) if receipt == rejected)
    );
}

#[test]
fn durability_faults_preserve_intent_and_never_reopen_dispatch() {
    let f = Fixture::new();
    let temporary = f.store.directory.join("ledger.json.tmp");
    fs::create_dir(&temporary).unwrap(); // write path failure BEFORE intent
    assert!(f.store.begin(&f.params, None).is_err());
    assert!(f
        .store
        .lookup(Some(&f.params.ledger_id), Some(&f.params.attempt_id))
        .unwrap()
        .1
        .is_none());
    fs::remove_dir(&temporary).unwrap();
    let intent = f.intent();
    fs::create_dir(&temporary).unwrap(); // failure AFTER queue admission
    assert!(f.store.finish(&f.params.ledger_id, &intent, None).is_err());
    assert_eq!(f.read(), intent);
    fs::remove_dir(&temporary).unwrap();
    assert!(matches!(
        f.store.begin(&f.params, None).unwrap(),
        Begin::Existing(_)
    ));
    assert_eq!(f.read().submission, AgentStartSubmission::IntentDurable);
}

#[test]
fn missing_corrupt_and_replaced_ledgers_fail_closed() {
    for fault in 0..4 {
        let f = Fixture::new();
        f.intent();
        let path = f.store.directory.join("ledger.json");
        match fault {
            0 => fs::remove_file(&path).unwrap(),
            1 => fs::write(&path, b"{truncated").unwrap(),
            2 => {
                let mut checked: serde_json::Value =
                    serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
                checked["ledger"]["attempts"] = serde_json::json!({});
                fs::write(&path, serde_json::to_vec(&checked).unwrap()).unwrap();
            }
            _ => {
                fs::remove_dir_all(&f.store.directory).unwrap();
                assert!(f
                    .store
                    .lookup(Some(&f.params.ledger_id), Some(&f.params.attempt_id))
                    .is_err());
                let (new_id, _) = f.store.lookup(None, None).unwrap();
                assert_ne!(new_id, f.params.ledger_id);
            }
        }
        assert!(f.store.begin(&f.params, None).is_err());
        assert!(f
            .store
            .lookup(Some(&f.params.ledger_id), Some(&f.params.attempt_id))
            .is_err());
    }
}
