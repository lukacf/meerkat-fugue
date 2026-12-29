//! Wake the original review coordinator once all selected native flows end.
//! Meerkat owns the run, event subscription, recipient inbox and deduplication.
//! A wake contains terminal states. Only the host verifies review verdicts.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use meerkat_contracts::WireContinuationStatus;
use meerkat_core::types::HandlingMode;
use meerkat_meta::UnifiedRuntime;
use meerkat_mob::{AgentIdentity, MobEvent, MobEventKind, MobHandle, MobRun, MobRunStatus, RunId};
use serde::Deserialize;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep, sleep_until, timeout};

use super::{ReviewIntent, admission_key, flow_id, reference_for};
use crate::review_requests::ReviewRequestStore;

/// Subscribe before the restart scan. Terminals racing that scan can arrive
/// twice, but always land under the same native continuation key.
pub(crate) async fn recover_notifications(
    runtime: &Arc<UnifiedRuntime>,
    store: ReviewRequestStore,
    member_lifecycle: Arc<Mutex<()>>,
) -> Result<(), String> {
    let service = runtime
        .mob_runtime()
        .agent_mob_mcp_state()
        .and_then(|state| state.continuation_service())
        .ok_or("native review completion requires the repository continuation service")?;
    if service.governs_work_authority() {
        return Err("native review completion requires an ungoverned host continuation".into());
    }
    let handle = runtime.mob_handle().observer();
    let subscription = handle
        .events()
        .subscribe()
        .await
        .map_err(|error| format!("subscribe to native review terminals: {error}"))?;
    let runtime = Arc::downgrade(runtime);
    let mut closing = handle.admission_closed();
    tokio::spawn(async move {
        let run = async {
            let mut events = subscription;
            loop {
                follow(
                    &runtime,
                    &handle,
                    &store,
                    &member_lifecycle,
                    &mut events.event_rx,
                )
                .await;
                // The stream closed. Subscribe before replay so no event can fall in the gap.
                events = loop {
                    sleep(Duration::from_secs(2)).await;
                    match handle.events().subscribe().await {
                        Ok(next) => break next,
                        Err(error) => {
                            tracing::warn!(%error, "native review subscription unavailable")
                        }
                    }
                };
            }
        };
        tokio::select! {
            biased;
            _ = closing.wait_for(Option::is_some) => {}
            () = run => {}
        }
    });
    Ok(())
}

async fn follow(
    runtime: &Weak<UnifiedRuntime>,
    handle: &MobHandle,
    store: &ReviewRequestStore,
    member_lifecycle: &Mutex<()>,
    events: &mut tokio::sync::mpsc::Receiver<MobEvent>,
) {
    // Scan once per connection. Retry only on an error or ambiguous commit.
    let mut scan = Some(Instant::now());
    loop {
        let event = tokio::select! {
            () = sleep_until(scan.unwrap_or_else(Instant::now)), if scan.is_some() => {
                scan = match replay(runtime, handle, store, member_lifecycle).await {
                    Ok(()) => None,
                    Err(error) => {
                        tracing::error!(%error, "could not recover native review notifications");
                        Some(Instant::now() + Duration::from_secs(30))
                    }
                };
                continue;
            }
            event = events.recv() => event,
        };
        let Some(event) = event else { return };
        let (run_id, flow) = match event.kind {
            MobEventKind::FlowCompleted {
                run_id, flow_id, ..
            }
            | MobEventKind::FlowFailed {
                run_id, flow_id, ..
            }
            | MobEventKind::FlowCanceled {
                run_id, flow_id, ..
            } => (run_id, flow_id),
            _ => continue,
        };
        if flow.as_str().starts_with("fugue-review-")
            && let Err(error) = notify(runtime, handle, store, member_lifecycle, &run_id).await
        {
            tracing::warn!(%run_id, %error, "native review notification needs recovery");
            scan.get_or_insert(Instant::now() + Duration::from_secs(2));
        }
    }
}

pub(crate) async fn replay(
    runtime: &Weak<UnifiedRuntime>,
    handle: &MobHandle,
    store: &ReviewRequestStore,
    member_lifecycle: &Mutex<()>,
) -> Result<()> {
    let reader = store.clone();
    let intents = tokio::task::spawn_blocking(move || reader.observed()).await??;
    let mut result = Ok(());
    for intent in intents {
        // One seed is enough. A round cannot be terminal before its first run.
        let reference = reference_for(handle.mob_id(), &intent)?;
        let first = reference
            .runs
            .first()
            .context("review without selected roles")?;
        if let Err(error) = notify(runtime, handle, store, member_lifecycle, first).await {
            // A failed wake must not starve other repository members.
            result = Err(error.context(format!("review round {}", intent.round)));
        }
    }
    result
}

struct TerminalRound {
    intent: ReviewIntent,
    statuses: BTreeMap<RunId, MobRunStatus>,
}

async fn terminal_round(handle: &MobHandle, id: &RunId) -> Result<Option<TerminalRound>> {
    // A reservation can outlive a partial admission. Missing or
    // nonterminal runs are never evidence that the whole round ended.
    let Some(run) = handle.flow_status(id.clone()).await? else {
        return Ok(None);
    };
    ensure!(
        &run.run_id == id && &run.mob_id == handle.mob_id(),
        "wrong native review run"
    );
    let Some(intent) = terminal_intent(&run)? else {
        return Ok(None);
    };
    // Events may arrive out of order. The host reads every canonical
    // run and emits one immutable continuation for the entire round.
    let reference = reference_for(handle.mob_id(), &intent)?;
    // The operator status tool needs management authority, which a
    // coordinator does not need. Return only terminal states, in key
    // order so every event and recovery scan commits the same bytes.
    let mut statuses = BTreeMap::from([(run.run_id, run.status)]);
    for other in reference.runs.iter().filter(|other| *other != id) {
        let Some(peer) = handle.flow_status(other.clone()).await? else {
            return Ok(None);
        };
        let Some(assignment) = terminal_intent(&peer)? else {
            return Ok(None);
        };
        ensure!(
            &peer.run_id == other && &peer.mob_id == handle.mob_id() && assignment == intent,
            "native review role does not match the original round"
        );
        statuses.insert(peer.run_id, peer.status);
    }
    Ok(Some(TerminalRound { intent, statuses }))
}

async fn notify(
    runtime: &Weak<UnifiedRuntime>,
    handle: &MobHandle,
    store: &ReviewRequestStore,
    member_lifecycle: &Mutex<()>,
    id: &RunId,
) -> Result<()> {
    let send = async {
        let Some(TerminalRound { intent, statuses }) = terminal_round(handle, id).await? else {
            return Ok(());
        };
        let key = format!("fugue-review-terminal:{}", intent.round);
        let notice = format!(
            "Native review round {} ended. This notice conveys no approval. Terminal status by run ID {}",
            intent.round,
            serde_json::to_string(&statuses)?
        );
        let reader = store.clone();
        let Some(caller) = tokio::task::spawn_blocking(move || reader.recipient(&intent)).await??
        else {
            return Ok(());
        };
        let binding = caller.binding();
        ensure!(
            binding.mob_id == handle.mob_id().as_str(),
            "foreign review recipient"
        );
        let member = AgentIdentity::from(binding.member.as_str());
        // The keyed send resolves the name again at commit. Fence that lookup
        // and the live checks against retirement and reuse, one notice at a time.
        let _lifecycle = member_lifecycle.lock().await;
        if handle.resolve_bridge_session_id(&member).await.as_ref()
            != Some(caller.origin_session_id())
            || handle
                .get_member(&member)
                .await?
                .is_none_or(|row| row.role.as_str() != binding.role)
        {
            // Do not redirect to a replacement job under a reused member name.
            tracing::debug!(%id, "original native review recipient has retired");
            return Ok(());
        }
        let runtime = runtime.upgrade().context("repository is shutting down")?;
        let state = runtime
            .mob_runtime()
            .agent_mob_mcp_state()
            .context("native continuation service unavailable")?;
        let receipt = state
            .mob_member_send_keyed_as_host(
                handle.mob_id(),
                member,
                notice.into(),
                HandlingMode::Queue,
                &key,
            )
            .await?;
        match receipt.status {
            WireContinuationStatus::Pending => {}
            WireContinuationStatus::Admitted {
                session_id,
                input_id,
            } => {
                ensure!(
                    session_id == caller.origin_session_id().to_string() && !input_id.is_empty(),
                    "native review completion was admitted outside its original session"
                );
            }
            WireContinuationStatus::Stranded | WireContinuationStatus::Refused { .. } => {
                tracing::error!(%id, "native review recipient could not accept completion");
            }
        }
        Ok(())
    };
    timeout(Duration::from_secs(15), send).await?
}

pub(super) fn terminal_intent(run: &MobRun) -> Result<Option<ReviewIntent>> {
    if !meerkat_mob::run::mob_machine_run_status_is_terminal(&run.run_id, &run.status)? {
        return Ok(None);
    }
    // A specialist may invoke another flow. Only the exact keyed admission
    // with the selected role targets can trigger a review notification.
    let Ok(intent) = ReviewIntent::deserialize(&run.activation_params) else {
        return Ok(None);
    };
    let Some(targets) = &run.role_targets else {
        return Ok(None);
    };
    let mut roles = targets.bound_roles();
    let Some((role, members)) = roles.next() else {
        return Ok(None);
    };
    if intent.schema_version != super::SCHEMA
        || roles.next().is_some()
        || intent.reviewers.members(role) != Some(members)
        || run.flow_id != flow_id(role)
        || run.run_id
            != RunId::for_work_execution(&run.mob_id, &run.flow_id, &admission_key(&intent)?)
    {
        return Ok(None);
    }
    Ok(Some(intent))
}
