use agent_broker_application::{
    BrokerError, BrokerErrorCode, BrokerErrorDisposition, CommandSessionId,
    CommandSessionOwnerRecord, SessionOwnerBinding, SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_domain::results::{
    AuthorityRecordedResult, AuthorityReleasedResult, MutationMetadata,
};
use agent_broker_domain::{
    AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision, Revision, Term,
};
use serde_json::Value;

use super::*;
use crate::{BrokerResponse, Operation, RequestId};

#[test]
fn owner_acquisition_round_trips_strict_v3() -> Result<(), Box<dyn std::error::Error>> {
    let request = OwnerAcquisitionRequestV3::new(
        RequestId::new("v3-acquire-1")?,
        CommandSessionId::new("session-a")?,
        SessionOwnerEpoch::INITIAL,
        SessionOwnerInstanceId::new("process-a")?,
    );
    let frame = encode_owner_acquisition_request_with_limit(&request, 16 * 1024)?;
    let decoded = decode_request_v3_with_limit(&frame, 16 * 1024)?;
    assert_eq!(decoded, BrokerRequestV3::AcquireOwner(request));
    Ok(())
}

#[test]
fn owner_status_request_round_trips_and_rejects_authority_fields()
-> Result<(), Box<dyn std::error::Error>> {
    let request = OwnerStatusRequestV3::new(
        RequestId::new("v3-status-1")?,
        CommandSessionId::new("session-a")?,
        SessionOwnerInstanceId::new("process-a")?,
    );
    let frame = encode_owner_status_request_with_limit(&request, 16 * 1024)?;
    assert_eq!(
        decode_request_v3_with_limit(&frame, 16 * 1024)?,
        BrokerRequestV3::OwnerStatus(request)
    );
    for extra in [
        ("expected_owner_epoch", Value::from(1)),
        ("owner_epoch", Value::from(1)),
        ("command_sequence", Value::from(1)),
    ] {
        let mut root: Value = serde_json::from_slice(&frame)?;
        root.as_object_mut()
            .ok_or("frame must be an object")?
            .insert(extra.0.to_owned(), extra.1);
        assert!(
            decode_request_v3_with_limit(&serde_json::to_vec(&root)?, 16 * 1024).is_err(),
            "owner.status must reject {}",
            extra.0
        );
    }
    let mut no_session: Value = serde_json::from_slice(&frame)?;
    no_session
        .as_object_mut()
        .ok_or("frame must be an object")?
        .remove("command_session_id");
    assert!(decode_request_v3_with_limit(&serde_json::to_vec(&no_session)?, 16 * 1024).is_err());
    let mut payload: Value = serde_json::from_slice(&frame)?;
    payload["payload"] = serde_json::json!({"x": 1});
    assert!(decode_request_v3_with_limit(&serde_json::to_vec(&payload)?, 16 * 1024).is_err());
    Ok(())
}

#[test]
fn owner_status_response_round_trips_found_absent_and_rejects_malformed()
-> Result<(), Box<dyn std::error::Error>> {
    let request_id = RequestId::new("v3-status-2")?;
    for (epoch, instance, found) in [
        (
            Some(SessionOwnerEpoch::new(2)?),
            Some(SessionOwnerInstanceId::new("process-b")?),
            true,
        ),
        (Some(SessionOwnerEpoch::new(1)?), None, true),
        (None, None, false),
    ] {
        let owner = match (epoch, instance.clone()) {
            (Some(epoch), Some(instance)) => {
                Some(CommandSessionOwnerRecord::acquired(epoch, instance))
            }
            (Some(_), None) => Some(CommandSessionOwnerRecord {
                binding: SessionOwnerBinding::LegacyInitial,
            }),
            (None, None) => None,
            (None, Some(_)) => return Err("unexpected invalid test case".into()),
        };
        let response = BrokerResponse::Success {
            request_id: request_id.clone(),
            result: crate::SuccessPayload::SessionOwnerStatus {
                owner,
                applied_index: 41,
            },
        };
        let frame = encode_response_v3_with_limit(&response, 16 * 1024)?;
        let decoded = decode_owner_status_response_with_limit(&frame, &request_id, 16 * 1024)?;
        assert_eq!(decoded.applied_index, 41);
        assert_eq!(decoded.owner.is_some(), found);
        assert_eq!(
            decoded
                .owner
                .as_ref()
                .map(CommandSessionOwnerRecord::owner_epoch),
            epoch
        );
        assert_eq!(
            decoded
                .owner
                .as_ref()
                .and_then(CommandSessionOwnerRecord::owner_instance_id)
                .cloned(),
            instance
        );
    }
    let wrong_id = RequestId::new("other")?;
    let frame = encode_response_v3_with_limit(
        &BrokerResponse::Success {
            request_id: request_id.clone(),
            result: crate::SuccessPayload::SessionOwnerStatus {
                owner: None,
                applied_index: 1,
            },
        },
        16 * 1024,
    )?;
    assert!(decode_owner_status_response_with_limit(&frame, &wrong_id, 16 * 1024).is_err());
    for mutation in [
        |value: &mut Value| {
            value["result"]["session_found"] = Value::Bool(true);
            value["result"]["owner_epoch"] = Value::from(2);
            value["result"]["owner_instance_id"] = Value::Null;
        },
        |value: &mut Value| {
            value["result"]["owner_epoch"] = Value::from(3);
        },
        |value: &mut Value| {
            value["result"]["extra"] = Value::from(1);
        },
    ] as [fn(&mut Value); 3]
    {
        let mut mutated: Value = serde_json::from_slice(&frame)?;
        mutation(&mut mutated);
        assert!(
            decode_owner_status_response_with_limit(
                &serde_json::to_vec(&mutated)?,
                &request_id,
                16 * 1024,
            )
            .is_err()
        );
    }
    Ok(())
}

/// The mutation payloads of the frozen v1 corpus are the payloads protocol v3 carries.
#[test]
fn every_owner_mutation_round_trips_strict_v3() -> Result<(), Box<dyn std::error::Error>> {
    let corpus = include_bytes!("../../../../compatibility/wire-v1/request_frames.ndjson");
    let mut mutations = 0;
    for frame in corpus.split_inclusive(|byte| *byte == b'\n') {
        let mut root: Value = serde_json::from_slice(frame)?;
        root["version"] = Value::from(3);
        root["command_session_id"] = Value::from("session-a");
        root["owner_epoch"] = Value::from(2);
        root["owner_instance_id"] = Value::from("process-a");
        root["command_sequence"] = Value::from(1);
        let decoded = decode_request_v3_with_limit(&serde_json::to_vec(&root)?, 16 * 1024);
        if root["operation"] == "health" {
            assert!(matches!(
                decoded,
                Err(ProtocolCodecError::InvalidRequest(message)) if message.contains("mutation-only")
            ));
            continue;
        }
        let BrokerRequestV3::Mutation(request) = decoded? else {
            return Err("expected an owner-aware mutation".into());
        };
        let encoded = encode_owner_mutation_request_with_limit(&request, 16 * 1024)?;
        assert_eq!(serde_json::from_slice::<Value>(&encoded)?, root);

        root["payload"]["extra"] = Value::from(1);
        assert!(decode_request_v3_with_limit(&serde_json::to_vec(&root)?, 16 * 1024).is_err());
        mutations += 1;
    }
    assert_eq!(mutations, 9);
    Ok(())
}

#[test]
fn acquisition_rejects_mutation_only_fields() {
    let frame = br#"{"version":3,"request_id":"v3-bad","operation":"acquire_command_session_owner","command_session_id":"session-a","expected_owner_epoch":1,"owner_epoch":2,"owner_instance_id":"process-a","payload":{}}
"#;
    assert!(decode_request_v3_with_limit(frame, 16 * 1024).is_err());
}

#[test]
fn v3_error_code_and_disposition_round_trip() -> Result<(), Box<dyn std::error::Error>> {
    let request_id = RequestId::new("v3-disposition")?;
    for (code, disposition) in [
        (BrokerErrorCode::Conflict, BrokerErrorDisposition::Committed),
        (BrokerErrorCode::Conflict, BrokerErrorDisposition::Rejected),
        (
            BrokerErrorCode::CommitOutcomeUnknown,
            BrokerErrorDisposition::Unknown,
        ),
    ] {
        let response = BrokerResponse::error(
            request_id.clone(),
            BrokerError::new(code, "disposition-test").with_disposition(disposition),
        );
        let frame = encode_response_v3_with_limit(&response, 16 * 1024)?;
        let value: Value = serde_json::from_slice(&frame)?;
        assert_eq!(
            value["error"]["disposition"].as_str(),
            Some(disposition.as_str())
        );
        let decoded = decode_owner_mutation_response_with_limit(
            &frame,
            &request_id,
            Operation::EnsureNamespace,
            16 * 1024,
        );
        let error = match decoded {
            Err(crate::ResponseDecodeError::Broker(error)) => error,
            other => return Err(format!("expected v3 Broker error, got {other:?}").into()),
        };
        assert_eq!(error.code(), code);
        assert_eq!(error.disposition(), disposition);
    }
    Ok(())
}

#[test]
fn v3_error_disposition_is_required_and_strict() -> Result<(), Box<dyn std::error::Error>> {
    let request_id = RequestId::new("v3-disposition-bad")?;
    for frame in [
        br#"{"version":3,"request_id":"v3-disposition-bad","ok":false,"error":{"code":"CONFLICT","message":"missing"}}
"#
        .as_slice(),
        br#"{"version":3,"request_id":"v3-disposition-bad","ok":false,"error":{"code":"CONFLICT","message":"unknown","disposition":"MAYBE"}}
"#
        .as_slice(),
    ] {
        assert!(matches!(
            decode_owner_mutation_response_with_limit(
                frame,
                &request_id,
                Operation::EnsureNamespace,
                16 * 1024
            ),
            Err(crate::ResponseDecodeError::Protocol(_))
        ));
    }
    Ok(())
}

#[test]
fn v3_error_encoding_preserves_v1_message_bound() -> Result<(), Box<dyn std::error::Error>> {
    let response = BrokerResponse::error(
        RequestId::new("v3-error-bound")?,
        BrokerError::new(
            BrokerErrorCode::InternalError,
            "x".repeat(crate::MAX_ERROR_MESSAGE_BYTES + 1),
        )
        .with_disposition(BrokerErrorDisposition::Committed),
    );
    assert!(encode_response_v3_with_limit(&response, 256 * 1024).is_err());
    Ok(())
}

#[test]
fn frozen_v1_does_not_accept_v3_owner_surface_and_v2_is_unsupported() {
    let v1_acquisition = br#"{"version":1,"request_id":"v1-reject-v3","operation":"acquire_command_session_owner","payload":{}}
"#;
    assert!(crate::decode_wire_request_with_limit(v1_acquisition, 16 * 1024).is_err());

    let v2_mutation = br#"{"version":2,"request_id":"v2-removed","operation":"namespace.ensure","command_session_id":"session-a","command_sequence":1,"payload":{"namespace_id":"v2-removed"}}
"#;
    assert_eq!(
        crate::decode_wire_request_with_limit(v2_mutation, 16 * 1024),
        Err(ProtocolCodecError::InvalidRequest(
            "Unsupported protocol version 2.".to_owned()
        ))
    );
}

#[test]
fn authority_requests_round_trip_and_reject_invalid_fields()
-> Result<(), Box<dyn std::error::Error>> {
    let record = AuthorityRecordRequestV3::new(
        RequestId::new("v3-authority-record-1")?,
        AuthorityFenceKey::new("leader:shard-1")?,
        AuthorityRevision::new(5)?,
        AuthorityId::new("authority-a")?,
        AuthorityOwnerId::new("process-a")?,
    );
    let record_frame = encode_authority_record_request_with_limit(&record, 16 * 1024)?;
    assert_eq!(
        decode_request_v3_with_limit(&record_frame, 16 * 1024)?,
        BrokerRequestV3::AuthorityRecord(record)
    );

    let release = AuthorityReleaseRequestV3::new(
        RequestId::new("v3-authority-release-1")?,
        AuthorityFenceKey::new("leader:shard-1")?,
        AuthorityRevision::new(5)?,
        AuthorityOwnerId::new("process-a")?,
    );
    let release_frame = encode_authority_release_request_with_limit(&release, 16 * 1024)?;
    assert_eq!(
        decode_request_v3_with_limit(&release_frame, 16 * 1024)?,
        BrokerRequestV3::AuthorityRelease(release)
    );

    for bad_frame in [
        br#"{"version":3,"request_id":"v3-auth-bad","operation":"authority.record","command_session_id":"session-a","key":"leader:shard-1","revision":5,"authority_id":"authority-a","owner_instance_id":"process-a","payload":{}}
"#.as_slice(),
        br#"{"version":3,"request_id":"v3-auth-bad","operation":"authority.record","key":"leader:shard-1","revision":5,"expected_revision":6,"authority_id":"authority-a","owner_instance_id":"process-a","payload":{}}
"#.as_slice(),
        br#"{"version":3,"request_id":"v3-auth-bad","operation":"authority.record","key":"leader:shard-1","revision":0,"authority_id":"authority-a","owner_instance_id":"process-a","payload":{}}
"#.as_slice(),
        br#"{"version":3,"request_id":"v3-auth-bad","operation":"authority.record","key":"leader:shard-1","revision":5,"owner_instance_id":"process-a","payload":{}}
"#.as_slice(),
        br#"{"version":3,"request_id":"v3-auth-bad","operation":"authority.release","key":"leader:shard-1","revision":5,"expected_revision":5,"owner_instance_id":"process-a","payload":{}}
"#.as_slice(),
        br#"{"version":3,"request_id":"v3-auth-bad","operation":"acquire_command_session_owner","command_session_id":"session-a","expected_owner_epoch":1,"key":"leader:shard-1","owner_instance_id":"process-a","payload":{}}
"#.as_slice(),
    ] {
        assert!(decode_request_v3_with_limit(bad_frame, 16 * 1024).is_err());
    }
    Ok(())
}

#[test]
fn authority_responses_round_trip_strict_v3() -> Result<(), Box<dyn std::error::Error>> {
    let request_id = RequestId::new("v3-authority-response")?;
    let metadata = MutationMetadata {
        term: Term::INITIAL,
        revision: Revision::new(1),
    };
    let recorded = BrokerResponse::success(
        request_id.clone(),
        crate::DispatchResult::AuthorityRecorded(AuthorityRecordedResult {
            metadata,
            key: AuthorityFenceKey::new("leader:shard-1")?,
            recorded_revision: AuthorityRevision::new(5)?,
        }),
    );
    let frame = encode_response_v3_with_limit(&recorded, 16 * 1024)?;
    let decoded_revision =
        decode_authority_record_response_with_limit(&frame, &request_id, 16 * 1024)?;
    assert_eq!(decoded_revision, AuthorityRevision::new(5)?);
    let raw: Value = serde_json::from_slice(&frame)?;
    assert_eq!(raw["result"]["recorded_revision"].as_u64(), Some(5));
    assert_eq!(raw["version"].as_u64(), Some(3));
    assert!(crate::encode_response_with_limit(&recorded, 16 * 1024).is_err());

    let released = BrokerResponse::success(
        request_id.clone(),
        crate::DispatchResult::AuthorityReleased(AuthorityReleasedResult {
            metadata,
            key: AuthorityFenceKey::new("leader:shard-1")?,
            floor_revision: AuthorityRevision::new(5)?,
        }),
    );
    let release_frame = encode_response_v3_with_limit(&released, 16 * 1024)?;
    let decoded_floor =
        decode_authority_release_response_with_limit(&release_frame, &request_id, 16 * 1024)?;
    assert_eq!(decoded_floor, AuthorityRevision::new(5)?);
    Ok(())
}

#[test]
fn authority_error_responses_decode_with_stable_codes_and_dispositions()
-> Result<(), Box<dyn std::error::Error>> {
    let request_id = RequestId::new("v3-authority-error")?;
    let response = BrokerResponse::error(
        request_id.clone(),
        BrokerError::new(BrokerErrorCode::StaleFence, "authority fence is superseded")
            .with_disposition(BrokerErrorDisposition::Rejected),
    );
    let frame = encode_response_v3_with_limit(&response, 16 * 1024)?;
    let error = match decode_authority_record_response_with_limit(&frame, &request_id, 16 * 1024) {
        Err(crate::ResponseDecodeError::Broker(error)) => error,
        other => return Err(format!("expected Broker authority error, got {other:?}").into()),
    };
    assert_eq!(error.code(), BrokerErrorCode::StaleFence);
    assert_eq!(error.disposition(), BrokerErrorDisposition::Rejected);

    let mismatched = decode_authority_record_response_with_limit(
        &frame,
        &RequestId::new("v3-other-request")?,
        16 * 1024,
    );
    assert!(matches!(
        mismatched,
        Err(crate::ResponseDecodeError::Protocol(_))
    ));
    Ok(())
}
