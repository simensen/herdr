//! Optional send-once launch protocol. Disk work runs outside the App loop;
//! the continuation revalidates the exact target before ordinary admission.
use std::sync::mpsc::Sender;

use crate::{
    api::schema::{
        AgentStartBinding, AgentStartOnceParams, AgentStartReceipt, Method, Request, ResponseResult,
    },
    app::App,
    events::AppEvent,
    persist::launch_receipts::{digest, Begin, LaunchAdmission},
};

use super::responses::{encode_error, encode_success};

fn receipt_response(
    id: String,
    ledger_id: String,
    receipt: Option<AgentStartReceipt>,
    persistence_error: Option<String>,
) -> String {
    encode_success(
        id,
        ResponseResult::AgentStartReceipt {
            ledger_id,
            receipt,
            evidence: "submission_only".into(),
            persistence_error,
        },
    )
}

impl App {
    fn launch_binding(&self, params: &AgentStartOnceParams) -> Option<AgentStartBinding> {
        let (ws_idx, pane_id) = self.parse_current_public_pane_id(&params.start.pane_id)?;
        let workspace = self.state.workspaces.get(ws_idx)?;
        let terminal_id = workspace.terminal_id(pane_id)?;
        if terminal_id.as_str() != params.terminal_id {
            return None;
        }
        let runtime = self.terminal_runtimes.get(terminal_id)?;
        let shell_pid = runtime.child_pid();
        let cwd = runtime.cwd();
        Some(AgentStartBinding {
            terminal_id: terminal_id.to_string(),
            server_instance: self.launch_instance.clone(),
            runtime_instance: runtime.instance_id(),
            shell_pid,
            shell_start_token: shell_pid.and_then(crate::platform::process_start_token),
            placement_digest: digest(&(
                workspace.id.as_str(),
                cwd.as_ref().map(|path| path.as_os_str().as_encoded_bytes()),
            ))
            .ok()?,
        })
    }

    pub(crate) fn handle_deferred_launch_request(
        &mut self,
        request: Request,
        respond_to: Sender<String>,
    ) -> bool {
        let store = self.launch_receipts.clone();
        let event_tx = self.event_tx.clone();
        let binding = match &request.method {
            Method::AgentStartOnce(params) => self.launch_binding(params),
            Method::AgentStartReceipt(_) => None,
            _ => return false,
        };
        let failure_respond_to = respond_to.clone();
        let failure_id = request.id.clone();
        let spawned = crate::thread_spawn::spawn_named("herdr-launch-receipt", move || {
            let id = request.id;
            let response = match request.method {
                Method::AgentStartOnce(params) => match store.begin(&params, binding) {
                    Ok(Begin::New(receipt)) => {
                        // A lost continuation leaves durable intent, not runnable restart work.
                        let _ = event_tx.blocking_send(AppEvent::AgentStartIntentReady {
                            id,
                            params,
                            receipt: Box::new(receipt),
                            respond_to,
                        });
                        return;
                    }
                    Ok(Begin::Existing(receipt)) => {
                        receipt_response(id, params.ledger_id, Some(receipt), None)
                    }
                    Err(err) => encode_error(
                        id,
                        "launch_receipt_unavailable",
                        format!("{err}; preserve this attempt, do not resend or fall back"),
                    ),
                },
                Method::AgentStartReceipt(params) => {
                    match store.lookup(params.ledger_id.as_deref(), params.attempt_id.as_deref()) {
                        Ok((ledger_id, receipt)) => receipt_response(id, ledger_id, receipt, None),
                        Err(err) => encode_error(
                            id,
                            "launch_receipt_unavailable",
                            format!("{err}; lookup failure is not permission to resend"),
                        ),
                    }
                }
                _ => return,
            };
            let _ = respond_to.send(response);
        });
        if let Err(err) = spawned {
            let _ = failure_respond_to.send(encode_error(
                failure_id,
                "launch_receipt_unavailable",
                format!("receipt worker unavailable: {err}; do not resend"),
            ));
        }
        false
    }

    pub(super) fn handle_agent_start_intent_ready(
        &mut self,
        id: String,
        params: AgentStartOnceParams,
        receipt: AgentStartReceipt,
        respond_to: Sender<String>,
    ) {
        let store = self.launch_receipts.clone();
        let event_tx = self.event_tx.clone();
        let failure_id = id.clone();
        let failure_ledger = params.ledger_id.clone();
        let failure_respond_to = respond_to.clone();
        let failure_receipt = receipt.clone();
        let spawned = crate::thread_spawn::spawn_named("herdr-launch-admission", move || {
            let ledger_id = params.ledger_id.clone();
            let result = store.admit(&ledger_id, &receipt, || {
                let (_owner, admission, completed) = LaunchAdmission::channel();
                // Keep the validated OS lock and admission owner until the App
                // decides or drops the event. The App never waits on this worker.
                event_tx
                    .blocking_send(AppEvent::AgentStartAdmissionReady {
                        params,
                        receipt: Box::new(receipt.clone()),
                        admission,
                    })
                    .map_err(|_| std::io::Error::other("admission event channel closed"))?;
                completed.recv().map_err(|_| {
                    std::io::Error::other("admission retired without a queue decision")
                })
            });
            let (receipt, error) = match result {
                Ok(progress) => progress,
                Err(error) => (
                    receipt,
                    Some(format!(
                        "{error}; admission unavailable; preserve original attempt, do not resend"
                    )),
                ),
            };
            let _ = respond_to.send(receipt_response(id, ledger_id, Some(receipt), error));
        });
        if let Err(err) = spawned {
            let _ = failure_respond_to.send(receipt_response(
                failure_id,
                failure_ledger,
                Some(failure_receipt),
                Some(format!(
                    "{err}; durable progress may be older; do not resend"
                )),
            ));
        }
    }

    pub(super) fn handle_agent_start_admission_ready(
        &mut self,
        params: AgentStartOnceParams,
        receipt: AgentStartReceipt,
        admission: LaunchAdmission,
    ) {
        // Atomic claim wins against owner retirement before any launch work.
        // Exact target is revalidated after the storage wait, not retargeted.
        admission.decide(|| {
            if self.state.should_quit
                || receipt.binding.is_none()
                || self.launch_binding(&params) != receipt.binding
            {
                Some("launch_target_changed_or_unavailable".into())
            } else {
                self.start_agent(params.start)
                    .err()
                    .map(|err| self.agent_start_error_body(err).code)
            }
        });
    }
}

#[cfg(test)]
mod tests;
