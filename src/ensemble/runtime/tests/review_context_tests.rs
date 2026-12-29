use super::*;

#[derive(Default)]
struct AdmissionScript {
    called: AtomicBool,
    result: Mutex<Option<String>>,
    finished: tokio::sync::Notify,
}

#[async_trait]
impl LlmClient for AdmissionScript {
    fn project_replay_messages(
        &self,
        messages: &[Message],
    ) -> std::result::Result<Vec<Message>, LlmError> {
        Ok(messages.to_vec())
    }

    fn stream<'a>(&'a self, request: &'a LlmRequest) -> LlmStream<'a> {
        let result = request.messages.iter().find_map(|message| match message {
            Message::ToolResults { results, .. } => results
                .iter()
                .find(|result| result.tool_use_id == "native-admission-context"),
            _ => None,
        });
        if let Some(result) = result {
            *self.result.lock().unwrap() = Some(result.text_content());
            self.finished.notify_one();
        }
        let mut events = Vec::new();
        let stop = if request
            .tools
            .iter()
            .any(|tool| tool.name == "fugue_admit_independent_review")
            && !self.called.swap(true, Ordering::SeqCst)
        {
            events.push(Ok(LlmEvent::ToolCallComplete {
                id: "native-admission-context".into(),
                name: "fugue_admit_independent_review".into(),
                args: json!({
                    "issue":{"kind":"identifier","identifier":"TEST-1"},
                    "repo":{"owner":"example","name":"app"},
                    "pull_request":7,"head_sha":"a".repeat(40),
                    "reviewers":{"reviewer":["alpha:reviewer"]},
                    "task":"Inspect the immutable candidate.",
                    "idempotency_key":"native-context-probe"
                }),
                meta: None,
            }));
            StopReason::ToolUse
        } else {
            events.push(Ok(LlmEvent::TextDelta {
                delta: "Ready.".into(),
                meta: None,
            }));
            StopReason::EndTurn
        };
        events.push(Ok(LlmEvent::UsageUpdate {
            usage: TurnUsage::host_declared(Provider::OpenAI, &request.model, Usage::default()),
        }));
        events.push(Ok(LlmEvent::Done {
            outcome: LlmDoneOutcome::success(stop),
        }));
        Box::pin(futures::stream::iter(events))
    }

    fn provider(&self) -> Provider {
        Provider::OpenAI
    }

    async fn health_check(&self) -> std::result::Result<(), LlmError> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_review_tool_reaches_host_without_governed_retained_work() {
    const NAME: &str =
        "review_context_tests::native_review_tool_reaches_host_without_governed_retained_work";
    if !isolated(NAME) {
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let mut config = fixture_config(temp.path());
    config.repositories.retain(|id, _| id.as_str() == "alpha");
    config.peers.clear();
    let repo = RepoId::try_from("alpha".to_owned()).unwrap();
    let mut queue_config =
        crate::meta_runtime::tests::test_meerkat_config(temp.path().join("queue"));
    queue_config.repository_runtime = Some(crate::config::RepositoryRuntimeBinding {
        repository: repo.clone(),
        state_path: config.state_root.join("alpha"),
    });
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let queue = crate::meta_runtime::MetaRuntimeRegistry::new(queue_config)
        .with_independent_review_config(crate::config::IndependentReviewConfig {
            enabled: true,
            ..Default::default()
        })
        .with_review_admission(sender);
    let client = Arc::new(AdmissionScript::default());
    let ensemble = EnsembleRuntime::build_inner(config, Some(client.clone()), Some(queue))
        .await
        .unwrap();
    let runtime = ensemble.repository(&repo).unwrap();
    runtime
        .mob_handle()
        .ensure_member(
            meerkat_mob::SpawnMemberSpec::host_root(
                "review_orchestrator",
                "issue_TEST-1__review_5Forchestrator",
            )
            .with_runtime_mode(MobRuntimeMode::AutonomousHost)
            .with_context(json!({"fugue":{"worktree_path":temp.path().join("alpha")}}))
            .with_initial_message("Inspect the candidate through native admission.".to_owned()),
        )
        .await
        .unwrap();

    // Exercise the actual model -> native dispatch -> queue hook boundary.
    // Dropping the command deliberately stops before tracker/GitHub access;
    // receiving it proves that the trusted native caller reached the host.
    let received = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::select! {
            message = receiver.recv() => matches!(
                message,
                Some(crate::orchestrator::InternalMessage::NativeReviewAdmission(_))
            ),
            _ = client.finished.notified() => false,
        }
    })
    .await;
    ensemble.shutdown().await.unwrap();
    assert!(
        matches!(received, Ok(true)),
        "native admission did not reach the host: {:?}",
        client.result.lock().unwrap()
    );
}

#[tokio::test]
async fn native_review_tool_refuses_missing_session_origin() {
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let session = crate::review_admission::ReviewSession::new(
        meerkat_core::MobMemberBinding {
            mob_id: "repository-one".into(),
            role: "review_orchestrator".into(),
            member: "recorded-coordinator".into(),
        },
        sender,
    );
    let request = serde_json::from_value(json!({
        "issue":{"kind":"identifier","identifier":"TEST-1"},
        "repo":{"owner":"example","name":"app"},
        "pull_request":7,"head_sha":"a".repeat(40),
        "reviewers":{"reviewer":["alpha:reviewer"]},
        "task":"Inspect the immutable candidate.",
        "idempotency_key":"missing-origin-probe"
    }))
    .unwrap();
    let result = session
        .admit(request, &meerkat_core::ToolDispatchContext::default())
        .await;
    assert!(matches!(
        result,
        Err(crate::review_admission::AdmissionFailure::MissingCaller)
    ));
    assert!(matches!(
        receiver.try_recv(),
        Err(tokio::sync::mpsc::error::TryRecvError::Empty)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_review_replays_missed_terminals_and_delivers_live_wakes_once() {
    const NAME: &str =
        "review_context_tests::native_review_replays_missed_terminals_and_delivers_live_wakes_once";
    if isolated(NAME) {
        exercise_review_notifications(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_review_replay_waits_for_retirement_and_skips_reused_name() {
    const NAME: &str =
        "review_context_tests::native_review_replay_waits_for_retirement_and_skips_reused_name";
    if isolated(NAME) {
        exercise_review_notifications(true).await;
    }
}

async fn exercise_review_notifications(retire_during_replay: bool) {
    use crate::review_admission::ReviewCaller;
    use crate::review_requests::{ReviewRequestDraft, ReviewRequestStore};
    use meerkat::{ContinuationKey, ContinuationOwner, ContinuationStatus};
    use meerkat_mob::{AgentIdentity, FlowRoleTargets, MobRunStatus, SpawnMemberSpec};

    let temp = tempfile::tempdir().unwrap();
    let mut config = fixture_config(temp.path());
    config.repositories.retain(|id, _| id.as_str() == "alpha");
    config.peers.clear();
    let repo = RepoId::try_from("alpha".to_owned()).unwrap();
    let mut queue_config =
        crate::meta_runtime::tests::test_meerkat_config(temp.path().join("queue"));
    queue_config.repository_runtime = Some(crate::config::RepositoryRuntimeBinding {
        repository: repo.clone(),
        state_path: config.state_root.join("alpha"),
    });
    let queue = crate::meta_runtime::MetaRuntimeRegistry::new(queue_config)
        .with_independent_review_config(crate::config::IndependentReviewConfig {
            enabled: true,
            reviewer_count: 2,
            ..Default::default()
        });
    let client = Arc::new(NativeReviewScript::default());
    let ensemble = EnsembleRuntime::build_inner(config, Some(client.clone()), Some(queue))
        .await
        .unwrap();
    let runtime = ensemble.repository(&repo).unwrap();
    let handle = runtime.mob_handle();
    let member = AgentIdentity::from("issue_TEST-1__review_5Forchestrator");
    let spec = SpawnMemberSpec::host_root("review_orchestrator", member.clone())
        .with_runtime_mode(MobRuntimeMode::AutonomousHost)
        .with_context(json!({"fugue":{"worktree_path":temp.path().join("alpha")}}))
        .with_initial_message("Wait for independent review.".to_owned());
    handle.ensure_member(spec.clone()).await.unwrap();
    let lifecycle = Arc::new(tokio::sync::Mutex::new(()));
    let session = handle.resolve_bridge_session_id(&member).await.unwrap();
    let caller = ReviewCaller::new(
        meerkat_core::MobMemberBinding {
            mob_id: handle.mob_id().to_string(),
            role: "review_orchestrator".into(),
            member: member.to_string(),
        },
        session.clone(),
    );

    // Reserve in a separate store so the first terminal precedes subscription.
    let store = ReviewRequestStore::new(temp.path().join("missed.sqlite3"));
    let mut draft = ReviewRequestDraft {
        candidate: serde_json::from_value(json!({
            "tracker_context":"test","issue_id":"10001","issue_identifier":"TEST-1",
            "repo":{"owner":"example","name":"app"},"pull_request":7,
            "base_branch":"main","head_sha":"a".repeat(40)
        }))
        .unwrap(),
        reviewers: FlowRoleTargets::new(["planner", "reviewer"].map(|role| {
            (
                role,
                [
                    meerkat_meta::member_comms_id::roster_member_id_for_identity(
                        member_identity(&repo, role).unwrap().as_str(),
                    ),
                ],
            )
        }))
        .unwrap(),
        task: "Inspect the immutable fixture candidate".into(),
        idempotency_key: crate::tools::IdempotencyKey("recovered".into()),
        supersedes: None,
    };
    let mut notices = Vec::new();
    for initial in [true, false] {
        let intent = store
            .reserve_for(draft.clone(), 2, Some(caller.clone()))
            .unwrap();
        let reference = crate::native_review::admit(&handle, &intent, 2)
            .await
            .unwrap();
        assert_eq!(reference.runs.len(), 2);
        notices.push(format!("Native review round {} ended.", intent.round));
        if initial {
            tokio::time::timeout(Duration::from_secs(40), async {
                for run_id in &reference.runs {
                    loop {
                        let run = handle.flow_status(run_id.clone()).await.unwrap().unwrap();
                        if !matches!(run.status, MobRunStatus::Pending | MobRunStatus::Running) {
                            assert_eq!(run.status, MobRunStatus::Completed, "{run:?}");
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            })
            .await
            .expect("review flows must finish before replay");
            if retire_during_replay {
                // Start recovery while cleanup owns the name and the old session
                // is still live. Resume the same scan after the name is reused.
                let guard = lifecycle.lock().await;
                let weak = Arc::downgrade(runtime);
                let replay =
                    crate::native_review::replay_notifications(&weak, &handle, &store, &lifecycle);
                tokio::pin!(replay);
                assert!(
                    tokio::time::timeout(Duration::from_secs(1), &mut replay)
                        .await
                        .is_err(),
                    "replay bypassed the member lifecycle lock"
                );
                handle.retire(member.clone()).await.unwrap();
                handle.ensure_member(spec.clone()).await.unwrap();
                assert_ne!(
                    handle.resolve_bridge_session_id(&member).await.unwrap(),
                    session
                );
                drop(guard);
                replay.await.unwrap();

                // Even a pending commit could later wake the replacement.
                let service = runtime
                    .mob_runtime()
                    .agent_mob_mcp_state()
                    .unwrap()
                    .continuation_service()
                    .unwrap();
                let owner = ContinuationOwner::Member {
                    mob_id: handle.mob_id().to_string(),
                    identity: member.to_string(),
                };
                let key = ContinuationKey::new(format!(
                    "member_send:fugue-review-terminal:{}",
                    intent.round
                ))
                .unwrap();
                assert!(matches!(
                    service.continuation_status(&owner, &key).await.unwrap(),
                    ContinuationStatus::NotCommitted
                ));
                ensemble.shutdown().await.unwrap();
                return;
            }
            // Competing recovery scans and subscribers must converge on one
            // native continuation, including for the next live terminal.
            for _ in 0..2 {
                crate::native_review::recover_notifications(
                    runtime,
                    store.clone(),
                    lifecycle.clone(),
                )
                .await
                .unwrap();
            }
        }
        tokio::time::timeout(Duration::from_secs(40), async {
            loop {
                let history = runtime
                    .mob_runtime()
                    .read_session_history(&session.to_string(), 0, None)
                    .await
                    .unwrap();
                let transcript: String = history
                    .messages
                    .iter()
                    .filter_map(|message| match message {
                        Message::User(user) => Some(user.text_content()),
                        Message::SystemNotice(notice) => Some(notice.model_projection_text()),
                        _ => None,
                    })
                    .collect();
                if notices.iter().all(|notice| transcript.contains(notice)) {
                    let statuses: BTreeMap<_, _> = reference
                        .runs
                        .iter()
                        .map(|id| (id, MobRunStatus::Completed))
                        .collect();
                    let expected = serde_json::to_string(&statuses).unwrap();
                    assert!(transcript.contains(&expected), "{transcript}");
                    for notice in &notices {
                        assert_eq!(transcript.matches(notice).count(), 1, "{notice}");
                    }
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("review terminal must reach the original member");
        crate::native_review::read(&handle, &intent.candidate, 2, &reference)
            .await
            .unwrap()
            .require_approval()
            .unwrap();
        draft.supersedes = Some(intent.round);
        draft.idempotency_key = crate::tools::IdempotencyKey("live".into());
    }
    assert_eq!(client.reviews.load(Ordering::SeqCst), 4);
    ensemble.shutdown().await.unwrap();
}
