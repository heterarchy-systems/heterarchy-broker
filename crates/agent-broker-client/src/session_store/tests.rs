use agent_broker_application::{CommandSessionId, SessionOwnerEpoch, SessionOwnerInstanceId};
use agent_broker_domain::NamespaceId;
use agent_broker_protocol::{BrokerRequest, EnsureNamespaceRequest, RequestId};
use tempfile::tempdir;

use super::{ClientSessionStoreError, DurableClientSessionStore};

#[test]
fn reserved_command_survives_reopen_and_blocks_takeover_until_acknowledged()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempdir()?;
    let path = directory.path().join("client-session.json");
    let session_id = CommandSessionId::new("durable-client-session")?;
    let owner_instance = SessionOwnerInstanceId::new("durable-client-process-a")?;
    let request = BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
        request_id: RequestId::new("durable-client-request-1")?,
        namespace_id: NamespaceId::new("durable-client-namespace")?,
    });

    let reserved = {
        let mut store = DurableClientSessionStore::open_or_create(&path, session_id.clone())?;
        let pending = store.begin_owner_acquisition(owner_instance.clone())?;
        assert_eq!(pending.expected_owner_epoch(), SessionOwnerEpoch::INITIAL);
        let owner = store.confirm_owner_acquisition(SessionOwnerEpoch::INITIAL)?;
        assert_eq!(owner.owner_instance_id(), &owner_instance);
        store.reserve_command(request.clone())?
    };

    let mut reopened = DurableClientSessionStore::open_or_create(&path, session_id)?;
    assert_eq!(reopened.in_flight()?, Some(reserved.clone()));
    assert!(matches!(
        reopened.begin_owner_acquisition(SessionOwnerInstanceId::new("durable-client-process-b")?),
        Err(ClientSessionStoreError::OperationBlocked(_))
    ));
    reopened.acknowledge_in_flight_outcome(reserved.identity())?;
    assert!(reopened.in_flight()?.is_none());
    let rejected = reopened.reserve_command(request)?;
    reopened.release_rejected_in_flight(rejected.identity())?;
    assert!(reopened.in_flight()?.is_none());
    assert_eq!(reopened.next_sequence()?, rejected.identity().sequence());
    assert!(matches!(
        reopened.begin_owner_acquisition(owner_instance),
        Err(ClientSessionStoreError::OperationBlocked(_))
    ));
    let takeover = reopened
        .begin_owner_acquisition(SessionOwnerInstanceId::new("durable-client-process-b")?)?;
    assert_eq!(takeover.expected_owner_epoch(), SessionOwnerEpoch::INITIAL);
    assert!(matches!(
        reopened.confirm_owner_acquisition(SessionOwnerEpoch::INITIAL),
        Err(ClientSessionStoreError::InvalidState(_))
    ));
    let owner_two = reopened.confirm_owner_acquisition(SessionOwnerEpoch::new(2)?)?;
    assert_eq!(owner_two.owner_epoch().get(), 2);
    Ok(())
}

#[test]
fn pending_owner_acquisition_survives_reopen_for_exact_retry()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempdir()?;
    let path = directory.path().join("pending-owner.json");
    let session_id = CommandSessionId::new("durable-client-pending-owner")?;
    let owner_instance = SessionOwnerInstanceId::new("durable-client-pending-process")?;
    let pending = {
        let mut store = DurableClientSessionStore::open_or_create(&path, session_id.clone())?;
        store.begin_owner_acquisition(owner_instance)?
    };

    let mut reopened = DurableClientSessionStore::open_or_create(&path, session_id)?;
    assert_eq!(reopened.pending_owner_acquisition()?, Some(pending));
    assert!(reopened.owner()?.is_none());
    let owner = reopened.confirm_owner_acquisition(SessionOwnerEpoch::INITIAL)?;
    assert_eq!(owner.owner_epoch(), SessionOwnerEpoch::INITIAL);
    assert!(reopened.pending_owner_acquisition()?.is_none());
    Ok(())
}

#[test]
fn exclusive_state_lock_rejects_second_local_owner() -> Result<(), Box<dyn std::error::Error>> {
    let directory = tempdir()?;
    let path = directory.path().join("client-session.json");
    let session_id = CommandSessionId::new("durable-client-lock")?;
    let first = DurableClientSessionStore::open_or_create(&path, session_id.clone())?;
    assert!(matches!(
        DurableClientSessionStore::open_or_create(&path, session_id),
        Err(ClientSessionStoreError::StateAlreadyOwned)
    ));
    drop(first);
    Ok(())
}

#[test]
fn corrupt_or_cross_session_state_fails_closed() -> Result<(), Box<dyn std::error::Error>> {
    let directory = tempdir()?;
    let path = directory.path().join("client-session.json");
    let session_id = CommandSessionId::new("durable-client-corrupt")?;
    drop(DurableClientSessionStore::open_or_create(
        &path,
        session_id.clone(),
    )?);
    std::fs::write(&path, b"{not-json")?;
    assert!(matches!(
        DurableClientSessionStore::open_or_create(&path, session_id),
        Err(ClientSessionStoreError::InvalidState(_))
    ));

    let other_path = directory.path().join("other-session.json");
    drop(DurableClientSessionStore::open_or_create(
        &other_path,
        CommandSessionId::new("durable-client-actual")?,
    )?);
    assert!(matches!(
        DurableClientSessionStore::open_or_create(
            &other_path,
            CommandSessionId::new("durable-client-expected")?,
        ),
        Err(ClientSessionStoreError::InvalidState(_))
    ));
    Ok(())
}

#[test]
fn lifecycle_decode_rejects_illegal_persisted_state_combinations()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempdir()?;
    let session_id = CommandSessionId::new("durable-client-illegal-combo")?;
    let unowned_bad_seq = directory.path().join("unowned-bad-seq.json");
    std::fs::write(
        &unowned_bad_seq,
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "session_id": session_id.as_str(),
            "owner": null,
            "pending_owner_acquisition": null,
            "next_sequence": 2,
            "in_flight": null
        }))?,
    )?;
    assert!(matches!(
        DurableClientSessionStore::open_or_create(&unowned_bad_seq, session_id.clone()),
        Err(ClientSessionStoreError::InvalidState(_))
    ));

    let request_frame = String::from_utf8(agent_broker_protocol::encode_request(
        &BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
            request_id: RequestId::new("dual-active-request")?,
            namespace_id: NamespaceId::new("dual-active-ns")?,
        }),
    )?)?;
    let dual_active = directory.path().join("dual-active.json");
    std::fs::write(
        &dual_active,
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "session_id": session_id.as_str(),
            "owner": { "owner_epoch": 1, "owner_instance_id": "owner-a" },
            "pending_owner_acquisition": { "expected_owner_epoch": 1, "owner_instance_id": "owner-b" },
            "next_sequence": 1,
            "in_flight": {
                "owner_epoch": 1,
                "owner_instance_id": "owner-a",
                "sequence": 1,
                "request_frame": request_frame
            }
        }))?,
    )?;
    assert!(matches!(
        DurableClientSessionStore::open_or_create(&dual_active, session_id),
        Err(ClientSessionStoreError::InvalidState(_))
    ));
    Ok(())
}
