//! Send-once admission evidence, independent of optional session snapshots.
//! No argv/payload is stored and nothing here is runnable after restart.
use std::{
    collections::BTreeMap,
    fs, io,
    io::{Read, Seek, Write},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, Sender},
        Arc,
    },
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::api::schema::{
    AgentStartBinding, AgentStartOnceParams, AgentStartReceipt, AgentStartSubmission,
};

#[derive(Clone, Debug)]
pub(crate) struct LaunchReceiptStore {
    directory: PathBuf,
    #[cfg(test)]
    save_fault: Option<SaveFault>,
    #[cfg(test)]
    read_barrier: Option<(
        std::sync::Arc<std::sync::Barrier>,
        std::sync::Arc<std::sync::Barrier>,
    )>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SaveFault {
    FileSync,
    Replace,
    DirectorySync,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Ledger {
    version: u32,
    id: String,
    lock_identity: (u64, u64),
    revision: u64,
    attempts: BTreeMap<String, AgentStartReceipt>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckedLedger<T = Ledger> {
    ledger: T,
    digest: String,
}

pub(crate) enum Begin {
    New(AgentStartReceipt),
    Existing(AgentStartReceipt),
}

/// One-shot App admission capability. The store worker retains ownership until
/// the App decides or drops the event; losing the owner before claim retires it.
#[derive(Debug)]
pub struct LaunchAdmission {
    pending: Arc<AtomicBool>,
    complete: Sender<Option<String>>,
}

pub(crate) struct AdmissionOwner(Arc<AtomicBool>);

impl Drop for AdmissionOwner {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl LaunchAdmission {
    pub(crate) fn channel() -> (AdmissionOwner, Self, Receiver<Option<String>>) {
        let pending = Arc::new(AtomicBool::new(true));
        let (complete, receiver) = std::sync::mpsc::channel();
        (
            AdmissionOwner(pending.clone()),
            Self { pending, complete },
            receiver,
        )
    }

    pub(crate) fn decide(self, submit: impl FnOnce() -> Option<String>) {
        // Claim/retirement is the in-memory admission linearization point.
        // There is no timeout followed by a still-usable queued event.
        if self.pending.swap(false, Ordering::AcqRel) {
            let _ = self.complete.send(submit());
        }
    }
}

pub(crate) fn digest(value: &impl Serialize) -> io::Result<String> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(value)?)))
}

impl LaunchReceiptStore {
    pub(crate) fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            #[cfg(test)]
            save_fault: None,
            #[cfg(test)]
            read_barrier: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_save_fault(mut self, fault: SaveFault) -> Self {
        self.save_fault = Some(fault);
        self
    }

    #[cfg(test)]
    fn check_fault(&self, stage: SaveFault) -> io::Result<()> {
        if self.save_fault == Some(stage) {
            return Err(io::Error::other(format!("injected {stage:?} failure")));
        }
        Ok(())
    }

    // Only a newly created directory can initialize a ledger. A missing file in
    // an existing directory fails closed. A new directory gets a NEW ledger ID;
    // old clients cannot silently switch to it and resubmit their old keys.
    fn with_ledger<T>(
        &self,
        initialize: bool,
        operation: impl FnOnce(&mut Ledger, &mut fs::File) -> io::Result<T>,
    ) -> io::Result<T> {
        let parent = self
            .directory
            .parent()
            .ok_or_else(|| io::Error::other("receipt directory has no parent"))?;
        if initialize {
            fs::create_dir_all(parent)?;
        }
        let created = if initialize {
            match crate::platform::create_remote_private_dir(&self.directory) {
                Ok(()) => true,
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => false,
                Err(err) => return Err(err),
            }
        } else {
            fs::metadata(&self.directory)?;
            false
        };
        let lock_path = self.directory.join("lock");
        let mut lock = if created {
            crate::platform::create_private_state_file(&lock_path)?
        } else {
            // Never repair a missing lock: another process can still hold the
            // unlinked incarnation. A fresh lock would split admission owners.
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&lock_path)?
        };
        lock.lock()?;
        let mut ledger = if created {
            crate::platform::sync_parent_directory(parent)?;
            let ledger = Ledger {
                version: 2,
                id: format!(
                    "{}-{}",
                    std::process::id(),
                    crate::terminal::TerminalId::alloc()
                ),
                lock_identity: crate::platform::state_file_identity(&lock)?,
                revision: 0,
                attempts: BTreeMap::new(),
            };
            lock.write_all(ledger.id.as_bytes())?;
            lock.sync_all()?;
            self.save(&ledger, &mut lock)?;
            ledger
        } else {
            self.load()?
        };
        self.validate_lock(&ledger, &mut lock)?;
        #[cfg(test)]
        if let Some((entered, release)) = &self.read_barrier {
            entered.wait();
            release.wait();
        }
        operation(&mut ledger, &mut lock)
    }

    fn load(&self) -> io::Result<Ledger> {
        let checked: CheckedLedger =
            serde_json::from_slice(&fs::read(self.directory.join("ledger.json"))?)?;
        if checked.ledger.version != 2 || digest(&checked.ledger)? != checked.digest {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "launch receipt ledger is corrupt or unsupported",
            ));
        }
        Ok(checked.ledger)
    }

    fn validate_lock(&self, ledger: &Ledger, owner: &mut fs::File) -> io::Result<()> {
        // A second Windows handle cannot read bytes locked by the owner, even
        // in the same process. The pathname handle is for identity only.
        let current = fs::File::open(self.directory.join("lock"))?;
        if crate::platform::state_file_identity(&current)? != ledger.lock_identity
            || crate::platform::state_file_identity(owner)? != ledger.lock_identity
        {
            return Err(io::Error::other(
                "receipt lock incarnation changed; do not resend",
            ));
        }
        owner.rewind()?;
        let mut id = String::new();
        owner.read_to_string(&mut id)?;
        if id != ledger.id {
            return Err(io::Error::other(
                "receipt lock incarnation changed; do not resend",
            ));
        }
        Ok(())
    }

    fn save(&self, ledger: &Ledger, owner: &mut fs::File) -> io::Result<()> {
        self.validate_lock(ledger, owner)?;
        if ledger.revision != 0 {
            let previous = self.load()?;
            if previous.id != ledger.id
                || previous.lock_identity != ledger.lock_identity
                || previous.revision.checked_add(1) != Some(ledger.revision)
            {
                return Err(io::Error::other(
                    "receipt storage changed before save; do not resend",
                ));
            }
        }
        let path = self.directory.join("ledger.json");
        let temporary_path = self.directory.join("ledger.json.tmp");
        // A crash can leave this private scratch file. It is never an intent or
        // a dispatch queue. The stable lock serializes all readers and writers.
        match fs::remove_file(&temporary_path) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
        let checked = CheckedLedger {
            digest: digest(ledger)?,
            ledger,
        };
        let bytes = serde_json::to_vec(&checked)?;
        let mut file = crate::platform::create_private_state_file(&temporary_path)?;
        file.write_all(&bytes)?;
        #[cfg(test)]
        self.check_fault(SaveFault::FileSync)?;
        file.sync_all()?;
        drop(file);
        #[cfg(test)]
        self.check_fault(SaveFault::Replace)?;
        crate::platform::replace_file(&temporary_path, &path)?;
        #[cfg(test)]
        self.check_fault(SaveFault::DirectorySync)?;
        crate::platform::sync_parent_directory(&self.directory)?;
        self.validate_lock(ledger, owner)
    }

    pub(crate) fn lookup(
        &self,
        ledger_id: Option<&str>,
        attempt_id: Option<&str>,
    ) -> io::Result<(String, Option<AgentStartReceipt>)> {
        self.with_ledger(
            ledger_id.is_none() && attempt_id.is_none(),
            |ledger, _owner| {
                if ledger_id.is_some_and(|id| id != ledger.id) {
                    return Err(io::Error::other(
                        "launch receipt ledger identity changed; do not resend",
                    ));
                }
                if attempt_id.is_some() && ledger_id.is_none() {
                    return Err(io::Error::other(
                        "lookup of an attempt requires its original ledger_id",
                    ));
                }
                Ok((
                    ledger.id.clone(),
                    attempt_id.and_then(|id| ledger.attempts.get(id)).cloned(),
                ))
            },
        )
    }

    pub(crate) fn begin(
        &self,
        params: &AgentStartOnceParams,
        binding: Option<AgentStartBinding>,
    ) -> io::Result<Begin> {
        if params.attempt_id.is_empty() {
            return Err(io::Error::other("attempt_id must not be empty"));
        }
        let parameter_digest = digest(params)?;
        self.with_ledger(false, |ledger, owner| {
            if ledger.id != params.ledger_id {
                return Err(io::Error::other(
                    "launch receipt ledger identity changed; do not resend",
                ));
            }
            if let Some(receipt) = ledger.attempts.get(&params.attempt_id) {
                if receipt.parameter_digest != parameter_digest {
                    return Err(io::Error::other(
                        "launch attempt conflicts with its immutable parameters/target",
                    ));
                }
                return Ok(Begin::Existing(receipt.clone()));
            }
            ledger.revision = ledger
                .revision
                .checked_add(1)
                .ok_or_else(|| io::Error::other("receipt revision overflow"))?;
            let receipt = AgentStartReceipt {
                attempt_id: params.attempt_id.clone(),
                parameter_digest,
                binding,
                revision: ledger.revision,
                submission: AgentStartSubmission::IntentDurable,
                refusal_code: None,
            };
            ledger
                .attempts
                .insert(params.attempt_id.clone(), receipt.clone());
            self.save(ledger, owner)?;
            Ok(Begin::New(receipt))
        })
    }

    #[cfg(test)]
    pub(crate) fn finish(
        &self,
        ledger_id: &str,
        original: &AgentStartReceipt,
        refusal_code: Option<String>,
    ) -> io::Result<AgentStartReceipt> {
        self.with_ledger(false, |ledger, owner| {
            self.finish_locked(ledger, owner, ledger_id, original, refusal_code)
        })
    }

    fn finish_locked(
        &self,
        ledger: &mut Ledger,
        owner: &mut fs::File,
        ledger_id: &str,
        original: &AgentStartReceipt,
        refusal_code: Option<String>,
    ) -> io::Result<AgentStartReceipt> {
        Self::validate_intent(ledger, ledger_id, original)?;
        ledger.revision = ledger
            .revision
            .checked_add(1)
            .ok_or_else(|| io::Error::other("receipt revision overflow"))?;
        let mut receipt = Self::live_receipt(original, refusal_code);
        receipt.revision = ledger.revision;
        ledger
            .attempts
            .insert(original.attempt_id.clone(), receipt.clone());
        self.save(ledger, owner)?;
        Ok(receipt)
    }

    fn validate_intent(
        ledger: &Ledger,
        ledger_id: &str,
        original: &AgentStartReceipt,
    ) -> io::Result<()> {
        if ledger.id != ledger_id
            || ledger.attempts.get(&original.attempt_id) != Some(original)
            || original.submission != AgentStartSubmission::IntentDurable
        {
            return Err(io::Error::other(
                "launch intent changed or disappeared; do not resend",
            ));
        }
        Ok(())
    }

    fn live_receipt(original: &AgentStartReceipt, refusal: Option<String>) -> AgentStartReceipt {
        let mut receipt = original.clone();
        receipt.submission = if refusal.is_some() {
            AgentStartSubmission::RejectedBeforeEnqueue
        } else {
            AgentStartSubmission::QueueAdmitted
        };
        receipt.refusal_code = refusal;
        receipt
    }

    pub(crate) fn admit(
        &self,
        ledger_id: &str,
        original: &AgentStartReceipt,
        submit: impl FnOnce() -> io::Result<Option<String>>,
    ) -> io::Result<(AgentStartReceipt, Option<String>)> {
        self.with_ledger(false, |ledger, owner| {
            // This validation checkpoint is under the same lock retained through
            // App admission and recording. It does not prevent external unlink,
            // truncation or replacement after validation from racing queue insertion.
            Self::validate_intent(ledger, ledger_id, original)?;
            let refusal = submit()?;
            let live = Self::live_receipt(original, refusal.clone());
            Ok(
                match self.finish_locked(ledger, owner, ledger_id, original, refusal) {
                    Ok(receipt) => (receipt, None),
                    Err(error) => (
                        live,
                        Some(format!(
                            "{error}; durable progress may be older; do not resend"
                        )),
                    ),
                },
            )
        })
    }
}

#[cfg(test)]
mod tests;
