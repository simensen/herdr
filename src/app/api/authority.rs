use std::sync::LazyLock;

use crate::api::schema::{
    AgentAuthorityClearStatus, AgentSessionInfo, PaneAgentAuthorityInfo,
    PaneClearAgentAuthorityIfParams, PaneHookAuthorityInfo, PaneTarget, ResponseResult,
};
use crate::app::App;

use super::responses::{encode_error, encode_success};

// Fresh on each server execution, including live handoff. Never persisted.
static SERVER_ID: LazyLock<String> = LazyLock::new(|| {
    format!(
        "server-{}-{}",
        std::process::id(),
        crate::terminal::TerminalId::alloc()
    )
});

impl App {
    fn pane_authority_info(
        &self,
        ws_idx: usize,
        pane_id: crate::layout::PaneId,
    ) -> Option<PaneAgentAuthorityInfo> {
        let terminal_id = self.state.workspaces.get(ws_idx)?.terminal_id(pane_id)?;
        let terminal = self.state.terminals.get(terminal_id)?;
        Some(PaneAgentAuthorityInfo {
            server_id: SERVER_ID.clone(),
            terminal_id: terminal_id.to_string(),
            effective_agent: terminal.effective_agent_label().map(str::to_string),
            detected_agent: terminal
                .detected_agent
                .map(crate::detect::agent_label)
                .map(str::to_string),
            basis: if terminal.hook_authority.is_some() {
                "hook"
            } else if terminal.detected_agent.is_some() {
                "process"
            } else {
                "none"
            }
            .to_string(),
            hook: terminal
                .hook_authority
                .as_ref()
                .map(|authority| PaneHookAuthorityInfo {
                    source: authority.source.clone(),
                    agent: authority.agent_label.clone(),
                    revision: authority.revision.clone(),
                    last_seq: terminal.authority_last_sequence(),
                    report_age_ms: u64::try_from(authority.reported_at.elapsed().as_millis())
                        .unwrap_or(u64::MAX),
                    session: authority
                        .session_ref
                        .as_ref()
                        .map(|session| AgentSessionInfo {
                            source: authority.source.clone(),
                            agent: authority.agent_label.clone(),
                            kind: session.kind,
                            value: session.value.clone(),
                        }),
                }),
        })
    }

    pub(super) fn handle_pane_agent_authority(&mut self, id: String, target: PaneTarget) -> String {
        let Some((ws_idx, pane_id)) = self.parse_pane_id(&target.pane_id) else {
            return encode_error(id, "pane_not_found", "pane not found");
        };
        let Some(authority) = self.pane_authority_info(ws_idx, pane_id) else {
            return encode_error(id, "pane_not_found", "terminal not found");
        };
        encode_success(id, ResponseResult::PaneAgentAuthority { authority })
    }

    pub(super) fn handle_pane_clear_agent_authority_if(
        &mut self,
        id: String,
        params: PaneClearAgentAuthorityIfParams,
    ) -> String {
        let Some((ws_idx, pane_id)) = self.parse_pane_id(&params.pane_id) else {
            return encode_error(id, "pane_not_found", "pane not found");
        };
        let Some(mut authority) = self.pane_authority_info(ws_idx, pane_id) else {
            return encode_error(id, "pane_not_found", "terminal not found");
        };
        let status = if authority.server_id != params.server_id
            || authority.terminal_id != params.terminal_id
        {
            AgentAuthorityClearStatus::Conflict
        } else if let Some(hook) = &authority.hook {
            if hook.revision != params.expected_revision {
                AgentAuthorityClearStatus::Conflict
            } else {
                // No queued event or await between validation and mutation. Both run
                // synchronously on this same server/state owner; the state operation
                // checks the revision again and retains ordinary publication effects.
                self.handle_internal_event(crate::events::AppEvent::HookAuthorityClearedIf {
                    pane_id,
                    expected_revision: params.expected_revision,
                });
                let Some(current) = self.pane_authority_info(ws_idx, pane_id) else {
                    return encode_error(id, "pane_not_found", "terminal not found");
                };
                authority = current;
                AgentAuthorityClearStatus::Applied
            }
        } else {
            AgentAuthorityClearStatus::Absent
        };
        encode_success(
            id,
            ResponseResult::PaneAgentAuthorityCleared { status, authority },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::schema::Request,
        config::Config,
        detect::{Agent, AgentState},
        workspace::Workspace,
    };
    use serde_json::{json, Value};

    fn call(app: &mut App, method: &str, params: Value) -> Value {
        let request: Request =
            serde_json::from_value(json!({"id":"test", "method":method, "params":params})).unwrap();
        serde_json::from_str(&app.handle_api_request(request)).unwrap()
    }

    fn report(app: &mut App, pane: &str, seq: u64) {
        assert_eq!(
            call(
                app,
                "pane.report_agent",
                json!({
                    "pane_id":pane, "source":"custom:owner", "agent":"ky", "state":"idle", "seq":seq,
                    "message":"private hook content"
                })
            )["result"]["type"],
            "ok"
        );
    }

    fn observe(app: &mut App, pane: &str) -> Value {
        call(app, "pane.agent_authority", json!({"pane_id":pane}))["result"]["authority"].clone()
    }

    fn clear_params(pane: &str, observation: &Value) -> Value {
        json!({"pane_id":pane, "server_id":observation["server_id"],
            "terminal_id":observation["terminal_id"], "expected_revision":observation["hook"]["revision"]})
    }

    fn app_with_terminal() -> (
        App,
        String,
        crate::terminal::TerminalId,
        tokio::sync::mpsc::Receiver<bytes::Bytes>,
    ) {
        let (_tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let mut app = App::new(
            &Config::default(),
            crate::app::AppPolicy::TEST,
            None,
            rx,
            crate::api::EventHub::default(),
        );
        app.state.workspaces = vec![Workspace::test_new("authority")];
        app.state.ensure_test_terminals();
        app.state.active = Some(0);
        let pane = app.state.workspaces[0].tabs[0].root_pane;
        let terminal = app.state.workspaces[0].terminal_id(pane).unwrap().clone();
        app.state
            .terminals
            .get_mut(&terminal)
            .unwrap()
            .set_detected_state(Some(Agent::Devin), AgentState::Idle);
        let (runtime, input) = crate::terminal::TerminalRuntime::test_with_channel(80, 24);
        app.state.insert_test_runtime(pane, runtime);
        let public = app.public_pane_id(0, pane).unwrap();
        (app, public, terminal, input)
    }

    #[tokio::test]
    async fn authority_api_fences_refresh_reacquisition_and_identity_without_input() {
        let (mut app, pane, _, mut input) = app_with_terminal();
        report(&mut app, &pane, 40);
        let first = observe(&mut app, &pane);
        assert_eq!(first["effective_agent"], "ky");
        assert_eq!(first["detected_agent"], "devin");
        assert_eq!(first["basis"], "hook");
        assert_eq!(first["hook"]["source"], "custom:owner");
        assert_eq!(first["hook"]["last_seq"], 40);
        assert!(!first.to_string().contains("private hook content"));
        assert_eq!(
            observe(&mut app, &pane)["hook"]["revision"],
            first["hook"]["revision"]
        );

        report(&mut app, &pane, 41); // identical payload refresh must invalidate the fence
        assert_eq!(
            call(
                &mut app,
                "pane.clear_agent_authority_if",
                clear_params(&pane, &first)
            )["result"]["status"],
            "conflict"
        );
        let refreshed = observe(&mut app, &pane);
        for field in ["server_id", "terminal_id"] {
            let mut wrong = clear_params(&pane, &refreshed);
            wrong[field] = json!("a different incarnation");
            assert_eq!(
                call(&mut app, "pane.clear_agent_authority_if", wrong)["result"]["status"],
                "conflict"
            );
        }
        assert_eq!(
            call(
                &mut app,
                "pane.clear_agent_authority_if",
                clear_params(&pane, &refreshed)
            )["result"]["status"],
            "applied"
        );
        let absent = call(
            &mut app,
            "pane.clear_agent_authority_if",
            clear_params(&pane, &refreshed),
        );
        assert_eq!(absent["result"]["status"], "absent");
        assert_eq!(absent["result"]["authority"]["effective_agent"], "devin");
        for stale in [40, 41] {
            report(&mut app, &pane, stale);
            assert!(observe(&mut app, &pane)["hook"].is_null());
        }
        report(&mut app, &pane, 42);
        assert_eq!(
            call(
                &mut app,
                "pane.clear_agent_authority_if",
                clear_params(&pane, &refreshed)
            )["result"]["status"],
            "conflict"
        );
        let reacquired = observe(&mut app, &pane);
        assert_eq!(reacquired["effective_agent"], "ky");
        assert_eq!(reacquired["hook"]["last_seq"], 42);
        assert_ne!(
            reacquired["hook"]["revision"],
            refreshed["hook"]["revision"]
        );
        assert!(
            input.try_recv().is_err(),
            "metadata read/clear must never send native input"
        );
    }

    #[tokio::test]
    async fn authority_clear_preserves_foreign_identity() {
        let (mut app, pane, terminal_id, mut input) = app_with_terminal();
        report(&mut app, &pane, 41);
        let foreign = crate::agent_resume::PersistedAgentSession {
            source: "herdr:devin".into(),
            agent: "devin".into(),
            session_ref: crate::agent_resume::AgentSessionRef {
                kind: crate::agent_resume::AgentSessionRefKind::Id,
                value: "exact-native-id".into(),
            },
        };
        let terminal = app.state.terminals.get_mut(&terminal_id).unwrap();
        terminal.persisted_agent_session = Some(foreign.clone());
        let before = observe(&mut app, &pane);
        assert_eq!(
            call(
                &mut app,
                "pane.clear_agent_authority_if",
                clear_params(&pane, &before)
            )["result"]["status"],
            "applied"
        );
        let terminal = &app.state.terminals[&terminal_id];
        assert_eq!(terminal.persisted_agent_session.as_ref(), Some(&foreign));
        assert_eq!(terminal.detected_agent, Some(Agent::Devin));
        assert!(input.try_recv().is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn authority_handoff_preserves_unknown_detection_after_hook_clear() {
        let (mut app, pane, terminal_id, mut input) = app_with_terminal();
        app.state
            .terminals
            .get_mut(&terminal_id)
            .unwrap()
            .set_detected_state(None, AgentState::Unknown);
        call(
            &mut app,
            "pane.report_agent",
            json!({"pane_id":pane, "source":"custom:owner", "agent":"devin", "state":"idle", "seq":41}),
        );
        let before = observe(&mut app, &pane);
        assert_eq!(before["effective_agent"], "devin");
        assert!(before["detected_agent"].is_null());
        let snapshot = app.state.terminals[&terminal_id]
            .handoff_agent_state()
            .unwrap();
        let encoded = serde_json::to_vec(&snapshot).unwrap();
        let decoded = serde_json::from_slice(&encoded).unwrap();
        let mut restored = crate::terminal::TerminalState::new(terminal_id.clone(), "/tmp".into());
        restored.restore_handoff_agent_state(decoded);
        app.state.terminals.insert(terminal_id, restored);
        let after = observe(&mut app, &pane);
        assert_eq!(after["effective_agent"], "devin");
        assert_eq!(after["basis"], "hook");
        assert!(after["detected_agent"].is_null());
        let cleared = call(
            &mut app,
            "pane.clear_agent_authority_if",
            clear_params(&pane, &after),
        );
        assert_eq!(cleared["result"]["status"], "applied");
        assert!(cleared["result"]["authority"]["effective_agent"].is_null());
        assert!(cleared["result"]["authority"]["detected_agent"].is_null());
        assert_eq!(cleared["result"]["authority"]["basis"], "none");
        assert!(input.try_recv().is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn authority_handoff_preserves_custom_claim_and_released_source_ordering() {
        let (mut app, pane, terminal_id, mut input) = app_with_terminal();
        report(&mut app, &pane, 41);
        let before = observe(&mut app, &pane);
        let transfer = |app: &mut App| {
            let snapshot = app.state.terminals[&terminal_id]
                .handoff_agent_state()
                .unwrap();
            let encoded = serde_json::to_vec(&snapshot).unwrap();
            let decoded = serde_json::from_slice(&encoded).unwrap();
            let mut restored =
                crate::terminal::TerminalState::new(terminal_id.clone(), "/tmp".into());
            restored.restore_handoff_agent_state(decoded);
            app.state.terminals.insert(terminal_id.clone(), restored);
        };
        transfer(&mut app);
        let after = observe(&mut app, &pane);
        assert_eq!(after["effective_agent"], "ky");
        assert_eq!(after["detected_agent"], "devin");
        assert_eq!(after["hook"]["last_seq"], 41);
        assert_ne!(after["hook"]["revision"], before["hook"]["revision"]);
        assert_eq!(
            call(
                &mut app,
                "pane.clear_agent_authority_if",
                clear_params(&pane, &before)
            )["result"]["status"],
            "conflict"
        );
        assert_eq!(
            call(
                &mut app,
                "pane.clear_agent_authority_if",
                clear_params(&pane, &after)
            )["result"]["status"],
            "applied"
        );
        transfer(&mut app); // no current authority, but the released source still has a high-water
        report(&mut app, &pane, 41);
        assert!(observe(&mut app, &pane)["hook"].is_null());
        report(&mut app, &pane, 42);
        assert_eq!(observe(&mut app, &pane)["hook"]["last_seq"], 42);
        assert!(input.try_recv().is_err());
    }
}
