use std::error::Error;
use std::io::{BufRead, BufReader};
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use agent_broker_application::{
    BrokerErrorCode, BrokerErrorDisposition, CommandIdentity, CommandSequence, CommandSessionId,
    SessionOwnerEpoch, SessionOwnerInstanceId,
};
use agent_broker_client::{BrokerClient, BrokerClientConfig, ClientError};
use agent_broker_domain::{
    AuthorityFenceKey, AuthorityId, AuthorityOwnerId, AuthorityRevision, NamespaceId, Revision,
    Term,
};
use agent_broker_protocol::{BrokerRequest, EnsureNamespaceRequest, RequestId};
use serde_json::Value;
use tempfile::tempdir;

struct RunningBroker {
    child: Child,
    client: BrokerClient,
}

impl RunningBroker {
    fn crash(mut self) -> Result<(), Box<dyn Error>> {
        self.client.close();
        self.child.kill()?;
        let _status = self.child.wait()?;
        Ok(())
    }
}

fn start_broker(state_path: &Path) -> Result<RunningBroker, Box<dyn Error>> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_agentbrokerd"))
        .arg("serve")
        .arg("--host")
        .arg("127.0.0.1")
        .arg("--port")
        .arg("0")
        .arg("--operations-port")
        .arg("0")
        .arg("--state-path")
        .arg(state_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or("agentbrokerd stdout was not piped")?;
    let mut reader = BufReader::new(stdout);
    let mut ready_line = String::new();
    if reader.read_line(&mut ready_line)? == 0 {
        return Err("agentbrokerd exited before emitting broker_ready".into());
    }
    let ready: Value = serde_json::from_str(&ready_line)?;
    if ready.get("event").and_then(Value::as_str) != Some("broker_ready") {
        return Err(format!("unexpected agentbrokerd ready event: {ready_line}").into());
    }
    if ready.get("runtime").and_then(Value::as_str) != Some("rust") {
        return Err("agentbrokerd did not report Rust runtime".into());
    }
    let host = ready
        .get("host")
        .and_then(Value::as_str)
        .ok_or("broker_ready host missing")?
        .parse::<IpAddr>()?;
    let port = ready
        .get("port")
        .and_then(Value::as_u64)
        .ok_or("broker_ready port missing")?;
    let port = u16::try_from(port)?;
    let client = BrokerClient::new(BrokerClientConfig {
        address: SocketAddr::new(host, port),
        timeout: Duration::from_secs(3),
        max_response_frame_bytes: 128 * 1024,
    })?;
    Ok(RunningBroker { child, client })
}

#[test]
fn acked_mutations_survive_hard_process_kill_and_restart() -> Result<(), Box<dyn Error>> {
    let directory = tempdir()?;
    let state_path = directory.path().join("broker-state.json");
    let mut first = start_broker(&state_path)?;

    let initial = first.client.health()?;
    assert_eq!(initial.term, Term::INITIAL);
    assert_eq!(initial.revision, Revision::new(0));
    let key = AuthorityFenceKey::new("leadership:survives-kill")?;
    let revision = AuthorityRevision::new(41)?;
    let owner = AuthorityOwnerId::new("process-a")?;
    first.client.authority_record(
        key.clone(),
        revision,
        AuthorityId::new("runtime-a")?,
        owner.clone(),
    )?;
    let session_id = CommandSessionId::new("survives-kill")?;
    first.client.acquire_command_session_owner(
        session_id.clone(),
        SessionOwnerEpoch::INITIAL,
        SessionOwnerInstanceId::new("process-a")?,
    )?;
    let committed_revision = first.client.health()?.revision;
    assert!(committed_revision > initial.revision);
    let refused = first.client.execute_owned(
        &CommandIdentity::new_with_owner(
            session_id.clone(),
            SessionOwnerEpoch::INITIAL,
            SessionOwnerInstanceId::new("process-a")?,
            CommandSequence::new(1)?,
        ),
        &BrokerRequest::EnsureNamespace(EnsureNamespaceRequest {
            request_id: RequestId::new("standalone-refusal")?,
            namespace_id: NamespaceId::new("project-a")?,
        }),
    );
    assert!(matches!(
        refused,
        Err(ClientError::Broker(error))
            if error.code() == BrokerErrorCode::InvalidRequest
                && error.disposition() == BrokerErrorDisposition::Rejected
    ));
    first.crash()?;

    let mut second = start_broker(&state_path)?;
    let recovered_health = second.client.health()?;
    assert_eq!(recovered_health.term, initial.term);
    assert_eq!(recovered_health.revision, committed_revision);
    // A lost owner record would bootstrap at epoch 1; a lost fence could not be released.
    let next_epoch = second.client.acquire_command_session_owner(
        session_id,
        SessionOwnerEpoch::INITIAL,
        SessionOwnerInstanceId::new("process-b")?,
    )?;
    assert_eq!(next_epoch.get(), 2);
    assert_eq!(
        second.client.authority_release(key, revision, owner)?,
        revision
    );
    second.crash()?;
    Ok(())
}
