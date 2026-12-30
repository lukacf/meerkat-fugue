use super::*;
use std::future::ready;

fn in_flight(identity: &AgentIdentity) -> IdentityRuntimeError {
    IdentityRuntimeError::IdentityWakeRetryable {
        identity: identity.clone(),
        session_id: None,
        detail: "eager restore is waking this member".into(),
    }
}

#[tokio::test]
async fn coordinator_can_finish_waking_after_bootstrap() -> Result<()> {
    let id = crate::meta_runtime::coordinator_spec()
        .map_err(anyhow::Error::msg)?
        .identity;
    let mut attempts = 0;
    wake_declared_member(&id, Duration::from_secs(5), || {
        attempts += 1;
        ready(match attempts {
            1 | 2 => Err(in_flight(&id)),
            _ => Ok(Some(())),
        })
    })
    .await?;
    assert_eq!(attempts, 3);
    Ok(())
}

#[tokio::test]
async fn only_retry_an_explicit_refusal_for_the_declared_identity() -> Result<()> {
    let id = AgentIdentity::parse("representative")?;
    for response in [
        Err(IdentityRuntimeError::UnknownIdentity(id.clone())),
        Err(in_flight(&AgentIdentity::parse("another")?)),
        Ok(None::<()>),
    ] {
        let mut first = Some(response);
        let result = wake_declared_member(&id, Duration::from_secs(1), || {
            ready(
                first
                    .take()
                    .expect("a non-retryable wake must not be repeated"),
            )
        })
        .await;
        assert!(result.is_err());
        assert!(first.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn wake_retries_share_the_original_deadline() -> Result<()> {
    let id = AgentIdentity::parse("representative")?;
    let refusal = wake_declared_member::<(), _>(&id, Duration::from_millis(10), || {
        ready(Err(in_flight(&id)))
    })
    .await
    .unwrap_err();
    assert!(
        refusal
            .downcast_ref::<tokio::time::error::Elapsed>()
            .is_some()
    );
    Ok(())
}
