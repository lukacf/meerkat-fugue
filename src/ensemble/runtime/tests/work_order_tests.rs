use super::*;

#[derive(Default)]
struct OrderScript {
    order: Mutex<Option<meerkat::WorkOrderRead>>,
    coder_peer: std::sync::OnceLock<String>,
    accepted: tokio::sync::Notify,
}

#[async_trait]
impl LlmClient for OrderScript {
    async fn health_check(&self) -> std::result::Result<(), LlmError> {
        Ok(())
    }

    fn project_replay_messages(
        &self,
        messages: &[Message],
    ) -> std::result::Result<Vec<Message>, LlmError> {
        Ok(messages.to_vec())
    }

    fn stream<'a>(&'a self, request: &'a LlmRequest) -> LlmStream<'a> {
        let task = request
            .messages
            .iter()
            .rev()
            .find_map(|msg| match msg {
                Message::User(user) => user.content.iter().find_map(|block| match block {
                    meerkat_core::ContentBlock::Text { text } if text.starts_with("ORDER_") => {
                        Some(text.as_str())
                    }
                    _ => None,
                }),
                _ => None,
            })
            .unwrap_or_else(|| {
                // This activation must come from native delivery by the
                // representative. No host turn starts the specialist.
                let transcript = serde_json::to_string(&request.messages).unwrap();
                let order = self.order.lock().unwrap();
                let id = &order.as_ref().unwrap().id;
                assert!(transcript.contains(&format!("Please handle order {id}")));
                "ORDER_ACCEPT"
            });
        let result = request.messages.iter().rev().find_map(|msg| match msg {
            Message::ToolResults { results, .. } => results.iter().find(|r| r.tool_use_id == task),
            _ => None,
        });
        for name in [
            "workgraph_order_offer",
            "workgraph_order_get",
            "workgraph_order_accept",
            "workgraph_order_close",
            "workgraph_order_pending",
            "send_message",
        ] {
            assert!(
                request.tools.iter().any(|tool| tool.name == name),
                "missing {name}"
            );
        }
        assert!(
            !request
                .tools
                .iter()
                .any(|t| t.name.starts_with("ensemble_delegat"))
        );
        let mut events = Vec::new();
        let stop = if let Some(result) = result {
            assert_eq!(
                result.is_error,
                task == "ORDER_MISSING_EVIDENCE",
                "{task} returned {}",
                result.text_content()
            );
            if task == "ORDER_ACCEPT" {
                self.accepted.notify_one();
            }
            events.push(LlmEvent::TextDelta {
                delta: "Order recorded.".into(),
                meta: None,
            });
            StopReason::EndTurn
        } else {
            let (name, args) = match task {
                "ORDER_NOTIFY" => {
                    let order = self.order.lock().unwrap();
                    let id = &order.as_ref().unwrap().id;
                    (
                        "send_message",
                        json!({"peer_id":self.coder_peer.get().unwrap(),
                            "body":format!("Please handle order {id}"), "handling_mode":"queue"}),
                    )
                }
                "ORDER_OFFER" | "ORDER_REPLAY" => (
                    "workgraph_order_offer",
                    json!({
                        "kind":"assign", "acceptor":{"kind":"identity","identity":"alpha:coder"},
                        "subject":{"proposed":{"title":"Check the release build"}},
                        "input_key":"build-1"
                    }),
                ),
                "ORDER_ACCEPT"
                | "ORDER_MISSING_EVIDENCE"
                | "ORDER_FAIL"
                | "ORDER_EVIDENCE"
                | "ORDER_COMPLETE" => {
                    let previous = self.order.lock().unwrap();
                    let order = previous.as_ref().unwrap();
                    let id = &order.id;
                    let version = order.version;
                    match task {
                        "ORDER_ACCEPT" => (
                            "workgraph_order_accept",
                            json!({"order_id":id,"expected_version":version,"input_key":"accept-1"}),
                        ),
                        "ORDER_EVIDENCE" => {
                            let meerkat::WorkOrderSubject::Item {
                                item_id,
                                item_revision,
                                ..
                            } = &order.subject
                            else {
                                panic!("missing accepted item")
                            };
                            (
                                "workgraph_add_evidence",
                                json!({"id":item_id,"expected_revision":item_revision,
                                    "evidence":{"id":"build-verified","kind":"finding","summary":"Build verified"}
                                }),
                            )
                        }
                        "ORDER_MISSING_EVIDENCE" => (
                            "workgraph_order_close",
                            json!({"order_id":id,"expected_version":version,"input_key":"unproven","outcome":"completed","evidence_ids":["not-recorded"]}),
                        ),
                        "ORDER_COMPLETE" => (
                            "workgraph_order_close",
                            json!({"order_id":id,"expected_version":version,"input_key":"close-1","outcome":"completed","evidence_ids":["build-verified"],"result":"Build verified"}),
                        ),
                        _ => (
                            "workgraph_order_close",
                            json!({"order_id":id,"expected_version":version,"input_key":"close-1","outcome":"failed","reason":{"note":"missing build target"}}),
                        ),
                    }
                }
                _ => panic!("unexpected order test turn"),
            };
            events.push(LlmEvent::ToolCallComplete {
                id: task.into(),
                name: name.into(),
                args,
                meta: None,
            });
            StopReason::ToolUse
        };
        events.push(LlmEvent::UsageUpdate {
            usage: TurnUsage::host_declared(Provider::OpenAI, &request.model, Usage::default()),
        });
        events.push(LlmEvent::Done {
            outcome: LlmDoneOutcome::success(stop),
        });
        Box::pin(futures::stream::iter(events.into_iter().map(Ok)))
    }

    fn provider(&self) -> Provider {
        Provider::OpenAI
    }
}

async fn read_order(
    runtime: &UnifiedRuntime,
    script: &OrderScript,
    expected: meerkat::WorkOrderState,
) {
    let service = runtime
        .workgraph_service()
        .unwrap()
        .bound_to(
            meerkat::WorkActor::host_principal(meerkat::WorkOwnerKey::principal("host").unwrap())
                .unwrap(),
        )
        .as_order_operator();
    let (orders, cursor) = service
        .operator_orders_page(Default::default())
        .await
        .unwrap();
    assert!(cursor.is_none());
    assert_eq!(orders.len(), 1, "{orders:?}");
    let order = &orders[0];
    assert_eq!(order.state, expected);
    let mut previous = script.order.lock().unwrap();
    if let Some(previous) = previous.as_ref() {
        assert_eq!(previous.id, order.id);
    }
    *previous = Some(order.clone());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_order_records_failed_assignment_after_restart() {
    if !isolated("work_order_tests::native_order_records_failed_assignment_after_restart") {
        return;
    }
    exercise_order(meerkat::WorkOrderCloseOutcome::Failed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_order_requires_evidence_and_survives_replay() {
    if !isolated("work_order_tests::native_order_requires_evidence_and_survives_replay") {
        return;
    }
    exercise_order(meerkat::WorkOrderCloseOutcome::Completed).await;
}

async fn exercise_order(outcome: meerkat::WorkOrderCloseOutcome) {
    // A real Core + Meta colony, with only the provider scripted.
    let temp = tempfile::tempdir().unwrap();
    let mut config = fixture_config(temp.path());
    config.repositories.retain(|id, _| id.as_str() == "alpha");
    config.peers.clear();
    let repo = RepoId::try_from("alpha".to_owned()).unwrap();
    let script = Arc::new(OrderScript::default());
    for restart in [false, true] {
        let ensemble = EnsembleRuntime::build_with_client(config.clone(), script.clone())
            .await
            .unwrap();
        let runtime = ensemble.repository(&repo).unwrap();
        let authority = runtime.identity_runtime().unwrap();
        let specialist = authority
            .registered_spec(&member_identity(&repo, "coder").unwrap())
            .await
            .unwrap();
        assert_eq!(specialist.spec.labels["console_group"], "alpha");
        assert_eq!(specialist.spec.profile.as_str(), "coder");
        assert!(
            !runtime
                .mob_handle()
                .list_flows()
                .iter()
                .any(|id| id.as_str().starts_with("ensemble-delegate-"))
        );
        if restart {
            read_order(runtime, &script, meerkat::WorkOrderState::Offered).await;
            member_probe(&ensemble, "alpha", REPRESENTATIVE, "ORDER_REPLAY").await;
            read_order(runtime, &script, meerkat::WorkOrderState::Offered).await;
            let (peer, _, _) = runtime.local_member_peer_info("alpha:coder").await.unwrap();
            script.coder_peer.set(peer).unwrap();
            member_probe(&ensemble, "alpha", REPRESENTATIVE, "ORDER_NOTIFY").await;
            tokio::time::timeout(Duration::from_secs(20), script.accepted.notified())
                .await
                .expect("the representative's peer notification must wake the specialist");
            read_order(runtime, &script, meerkat::WorkOrderState::Accepted).await;
            if outcome == meerkat::WorkOrderCloseOutcome::Completed {
                member_probe(&ensemble, "alpha", "coder", "ORDER_MISSING_EVIDENCE").await;
                read_order(runtime, &script, meerkat::WorkOrderState::Accepted).await;
                member_probe(&ensemble, "alpha", "coder", "ORDER_EVIDENCE").await;
                member_probe(&ensemble, "alpha", "coder", "ORDER_COMPLETE").await;
            } else {
                member_probe(&ensemble, "alpha", "coder", "ORDER_FAIL").await;
            }
            read_order(runtime, &script, meerkat::WorkOrderState::Closed).await;
            let recorded = script.order.lock().unwrap();
            let closure = recorded.as_ref().unwrap().closure.as_ref().unwrap();
            assert_eq!(closure.outcome, outcome);
            if outcome == meerkat::WorkOrderCloseOutcome::Completed {
                assert_eq!(closure.evidence.len(), 1);
                assert_eq!(closure.result.as_deref(), Some("Build verified"));
            }
        } else {
            member_probe(&ensemble, "alpha", REPRESENTATIVE, "ORDER_OFFER").await;
            read_order(runtime, &script, meerkat::WorkOrderState::Offered).await;
        }
        drop(authority);
        ensemble.shutdown().await.unwrap();
    }
}
