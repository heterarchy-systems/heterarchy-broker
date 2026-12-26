use std::error::Error;

use agent_broker_protocol::RequestId;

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
