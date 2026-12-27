use std::error::Error;

use agent_broker_application::{BrokerErrorCode, BrokerErrorDisposition};
use agent_broker_domain::{
    ConsumerGroupId, ConsumerId, Generation, LeaseEpoch, LeaseId, NamespaceId, Revision, TaskId,
    TaskStatus, Term, TimestampMs,
};
use agent_broker_protocol::{
    BrokerResponse, DEFAULT_MAX_FRAME_BYTES, ErrorPayload, HealthRequest, MAX_ERROR_MESSAGE_BYTES,
    ProtocolCodecError, RequestId, SuccessPayload, decode_request, decode_request_with_limit,
    decode_wire_request_with_limit, encode_request, encode_request_with_limit,
    encode_response_with_limit,
};

const REQUEST_CORPUS: &[u8] =
    include_bytes!("../../../compatibility/wire-v1/request_frames.ndjson");
const RESPONSE_CORPUS: &[u8] =
    include_bytes!("../../../compatibility/wire-v1/response_frames.ndjson");

fn request_id(value: &str) -> Result<RequestId, Box<dyn Error>> {
    Ok(RequestId::new(value)?)
}

fn term() -> Result<Term, Box<dyn Error>> {
    Ok(Term::new(2)?)
}

fn success(request_id: RequestId, result: SuccessPayload) -> BrokerResponse {
    BrokerResponse::Success { request_id, result }
}

fn reference_responses() -> Result<Vec<BrokerResponse>, Box<dyn Error>> {
    let mut responses = basic_reference_responses()?;
    responses.extend(membership_reference_responses()?);
    responses.extend(lease_reference_responses()?);
    responses.push(BrokerResponse::Error {
        request_id: request_id("resp-error")?,
        error: ErrorPayload {
            code: BrokerErrorCode::StaleFence,
            message: "stale lease".to_owned(),
            disposition: BrokerErrorDisposition::Unknown,
        },
    });
    Ok(responses)
}

fn basic_reference_responses() -> Result<Vec<BrokerResponse>, Box<dyn Error>> {
    Ok(vec![
        success(
            request_id("resp-health")?,
            SuccessPayload::Health {
                protocol_version: 1,
                term: term()?,
                revision: Revision::new(7),
            },
        ),
        success(
            request_id("resp-namespace")?,
            SuccessPayload::Namespace {
                term: term()?,
                revision: Revision::new(7),
                namespace_id: NamespaceId::new("project-a")?,
                namespace_revision: Revision::new(3),
            },
        ),
        success(
            request_id("resp-publish")?,
            SuccessPayload::TaskPublished {
                term: term()?,
                revision: Revision::new(7),
                task_id: TaskId::new("task-1")?,
                task_revision: Revision::new(4),
                status: TaskStatus::Queued,
            },
        ),
    ])
}

fn membership_reference_responses() -> Result<Vec<BrokerResponse>, Box<dyn Error>> {
    Ok(vec![
        success(
            request_id("resp-group")?,
            SuccessPayload::ConsumerGroup {
                term: term()?,
                revision: Revision::new(7),
                group_id: ConsumerGroupId::new("engineering")?,
                generation: Generation::new(5),
                group_revision: Revision::new(6),
                member_count: 2,
            },
        ),
        success(
            request_id("resp-heartbeat")?,
            SuccessPayload::Heartbeat {
                term: term()?,
                revision: Revision::new(7),
                group_id: ConsumerGroupId::new("engineering")?,
                member_id: ConsumerId::new("worker-a")?,
                generation: Generation::new(5),
                member_revision: Revision::new(8),
            },
        ),
    ])
}

fn lease_reference_responses() -> Result<Vec<BrokerResponse>, Box<dyn Error>> {
    Ok(vec![
        success(
            request_id("resp-claim-empty")?,
            SuccessPayload::TaskClaimed {
                term: term()?,
                revision: Revision::new(7),
                claimed: None,
                generation: Generation::new(5),
            },
        ),
        success(
            request_id("resp-renew")?,
            SuccessPayload::TaskLeaseRenewed {
                term: term()?,
                revision: Revision::new(7),
                task_id: TaskId::new("task-1")?,
                task_revision: Revision::new(9),
                lease_id: LeaseId::new("lease-1")?,
                lease_epoch: LeaseEpoch::new(2),
                lease_expires_at_ms: TimestampMs::new(35_000),
                generation: Generation::new(5),
            },
        ),
        success(
            request_id("resp-complete")?,
            SuccessPayload::TaskCompleted {
                term: term()?,
                revision: Revision::new(7),
                task_id: TaskId::new("task-1")?,
                task_revision: Revision::new(10),
                status: TaskStatus::Completed,
            },
        ),
    ])
}

#[test]
fn frozen_health_request_round_trips_and_every_v1_mutation_is_refused() -> Result<(), Box<dyn Error>>
{
    let mut frames = REQUEST_CORPUS.split_inclusive(|byte| *byte == b'\n');
    let health = frames.next().ok_or("missing health corpus frame")?;
    assert_eq!(encode_request(&decode_request(health)?)?, health);

    let mut refused = 0;
    for frame in frames {
        assert!(matches!(
            decode_wire_request_with_limit(frame, DEFAULT_MAX_FRAME_BYTES),
            Err(ProtocolCodecError::InvalidRequest(message))
                if message.starts_with("unsupported Broker operation")
        ));
        refused += 1;
    }
    assert_eq!(refused, 9);
    Ok(())
}

#[test]
fn response_encoder_matches_corpus_byte_for_byte() -> Result<(), Box<dyn Error>> {
    let expected = RESPONSE_CORPUS
        .split_inclusive(|byte| *byte == b'\n')
        .filter(|frame| !frame.is_empty())
        .collect::<Vec<_>>();
    let responses = reference_responses()?;
    assert_eq!(responses.len(), expected.len());
    for (response, expected_frame) in responses.iter().zip(expected) {
        assert_eq!(
            encode_response_with_limit(response, DEFAULT_MAX_FRAME_BYTES)?,
            expected_frame
        );
    }
    Ok(())
}

#[test]
fn strict_request_decoder_rejects_schema_and_type_drift() {
    let invalid_frames: [&[u8]; 6] = [
        br#"{"version":1,"request_id":"x","operation":"health","payload":{},"extra":1}"#,
        br#"{"version":1,"request_id":"x","operation":"health","payload":{"extra":1}}"#,
        br#"{"version":1,"request_id":"x","operation":"health"}"#,
        br#"{"version":2,"request_id":"x","operation":"health","payload":{}}"#,
        br#"{"version":1,"request_id":"x","operation":"unknown","payload":{}}"#,
        br#"{"version":1,"request_id":"?","operation":"health","payload":{}}"#,
    ];
    for frame in invalid_frames {
        assert!(matches!(
            decode_request(frame),
            Err(ProtocolCodecError::InvalidRequest(_))
        ));
    }
}

#[test]
fn codec_enforces_request_response_bounds() -> Result<(), Box<dyn Error>> {
    let health = HealthRequest {
        request_id: request_id("bound-check")?,
    };
    assert!(matches!(
        encode_request_with_limit(&health, 8),
        Err(ProtocolCodecError::FrameTooLarge { .. })
    ));
    assert!(matches!(
        decode_request_with_limit(br#"{"version":1}"#, 4),
        Err(ProtocolCodecError::FrameTooLarge { .. })
    ));

    let error_response = BrokerResponse::Error {
        request_id: request_id("large-error")?,
        error: ErrorPayload {
            code: BrokerErrorCode::InvalidRequest,
            message: "x".repeat(MAX_ERROR_MESSAGE_BYTES + 1),
            disposition: BrokerErrorDisposition::Unknown,
        },
    };
    assert!(matches!(
        encode_response_with_limit(&error_response, DEFAULT_MAX_FRAME_BYTES),
        Err(ProtocolCodecError::ErrorMessageTooLarge { .. })
    ));
    Ok(())
}
