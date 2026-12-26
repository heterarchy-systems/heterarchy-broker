use std::error::Error;

use agent_broker_protocol::{Operation, PROTOCOL_VERSION, RequestId};

#[test]
fn operation_wire_names_round_trip_and_reject_unknown() -> Result<(), Box<dyn Error>> {
    assert_eq!(PROTOCOL_VERSION, 1);
    for (operation, wire_name) in [
        (Operation::Health, "health"),
        (Operation::EnsureNamespace, "namespace.ensure"),
        (Operation::PublishTask, "task.publish"),
        (Operation::EnsureConsumerGroup, "group.ensure"),
        (Operation::JoinConsumerGroup, "group.join"),
        (Operation::Heartbeat, "group.heartbeat"),
        (Operation::LeaveConsumerGroup, "group.leave"),
        (Operation::ClaimTask, "task.claim"),
        (Operation::RenewTaskLease, "task.renew"),
        (Operation::CompleteTask, "task.complete"),
    ] {
        assert_eq!(operation.as_str(), wire_name);
        assert_eq!(Operation::try_from(wire_name)?, operation);
    }
    assert!(Operation::try_from("task.unknown").is_err());
    Ok(())
}

#[test]
fn request_id_enforces_ascii_identifier_bounds() -> Result<(), Box<dyn Error>> {
    assert_eq!(RequestId::new("A0_.:-request")?.as_str(), "A0_.:-request");
    let max_length = format!("a{}", "x".repeat(127));
    assert_eq!(RequestId::new(max_length.clone())?.as_str(), max_length);
    for invalid in [
        "",
        "-starts-with-punctuation",
        "contains space",
        "한글",
        &format!("a{}", "x".repeat(128)),
    ] {
        assert!(RequestId::new(invalid).is_err());
    }
    Ok(())
}
