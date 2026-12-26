use std::collections::BTreeMap;
use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use agent_broker_application::{BrokerError, BrokerErrorCode};
use rustls::RootCertStore;
use rustls::client::ClientConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::{ServerConfig, WebPkiClientVerifier};

use crate::raft_type_config::AgentBrokerRaftNodeId;

const CA_CERTIFICATE_FILE: &str = "ca.pem";

/// File-backed mandatory mTLS configuration for a static Agent Broker Raft cluster.
///
/// The directory convention is deliberately deterministic:
///
/// - `ca.pem`
/// - `node-{id}.pem`
/// - `node-{id}-key.pem`
///
/// Certificate/key contents are loaded only during cluster startup.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ClusterRaftTlsConfig {
    directory: PathBuf,
}

impl ClusterRaftTlsConfig {
    /// Create mandatory cluster TLS configuration from a deterministic certificate directory.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] when the directory path is empty.
    pub fn new(directory: impl Into<PathBuf>) -> Result<Self, BrokerError> {
        let directory = directory.into();
        if directory.as_os_str().is_empty() {
            return Err(invalid_tls_configuration(
                "cluster Raft TLS directory must not be empty",
            ));
        }
        Ok(Self { directory })
    }

    pub(crate) fn load(
        &self,
        local_node_id: AgentBrokerRaftNodeId,
        node_ids: impl Iterator<Item = AgentBrokerRaftNodeId>,
    ) -> Result<LoadedClusterRaftTls, BrokerError> {
        let ca_chain = read_certificates(&self.directory.join(CA_CERTIFICATE_FILE))?;
        if ca_chain.is_empty() {
            return Err(invalid_tls_configuration(
                "cluster Raft TLS CA bundle must contain at least one certificate",
            ));
        }

        let mut roots = RootCertStore::empty();
        for certificate in &ca_chain {
            roots.add(certificate.clone()).map_err(|_error| {
                invalid_tls_configuration("cluster Raft TLS CA certificate is invalid")
            })?;
        }

        let local_chain =
            read_certificates(&node_certificate_path(&self.directory, local_node_id))?;
        if local_chain.is_empty() {
            return Err(invalid_tls_configuration(
                "cluster Raft TLS local certificate chain is empty",
            ));
        }
        let local_key = read_private_key(&node_key_path(&self.directory, local_node_id))?;

        let mut pinned_peer_certificates = BTreeMap::new();
        for node_id in node_ids {
            let peer_chain = read_certificates(&node_certificate_path(&self.directory, node_id))?;
            let peer_leaf = peer_chain.into_iter().next().ok_or_else(|| {
                invalid_tls_configuration("cluster Raft TLS peer certificate chain is empty")
            })?;
            pinned_peer_certificates.insert(node_id, peer_leaf);
        }

        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let client_config = ClientConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_error| {
                invalid_tls_configuration("cluster Raft TLS client protocol configuration failed")
            })?
            .with_root_certificates(roots.clone())
            .with_client_auth_cert(local_chain.clone(), local_key.clone_key())
            .map_err(|_error| {
                invalid_tls_configuration("cluster Raft TLS client identity is invalid")
            })?;

        let client_verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
                .build()
                .map_err(|_error| {
                    invalid_tls_configuration(
                        "cluster Raft TLS client verifier configuration failed",
                    )
                })?;
        let server_config = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|_error| {
                invalid_tls_configuration("cluster Raft TLS server protocol configuration failed")
            })?
            .with_client_cert_verifier(client_verifier)
            .with_single_cert(local_chain, local_key)
            .map_err(|_error| {
                invalid_tls_configuration("cluster Raft TLS server identity is invalid")
            })?;

        Ok(LoadedClusterRaftTls {
            local_node_id,
            client_config: Arc::new(client_config),
            server_config: Arc::new(server_config),
            pinned_peer_certificates,
        })
    }
}

/// Loaded TLS material. Deliberately omits certificate/key bytes from `Debug`.
#[derive(Clone)]
pub(crate) struct LoadedClusterRaftTls {
    local_node_id: AgentBrokerRaftNodeId,
    client_config: Arc<ClientConfig>,
    server_config: Arc<ServerConfig>,
    pinned_peer_certificates: BTreeMap<AgentBrokerRaftNodeId, CertificateDer<'static>>,
}

impl std::fmt::Debug for LoadedClusterRaftTls {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LoadedClusterRaftTls")
            .field("local_node_id", &self.local_node_id)
            .field("peer_count", &self.pinned_peer_certificates.len())
            .finish_non_exhaustive()
    }
}

impl LoadedClusterRaftTls {
    #[must_use]
    pub(crate) fn client_config(&self) -> Arc<ClientConfig> {
        Arc::clone(&self.client_config)
    }

    #[must_use]
    pub(crate) fn server_config(&self) -> Arc<ServerConfig> {
        Arc::clone(&self.server_config)
    }

    #[must_use]
    pub(crate) fn pinned_peer_certificate(
        &self,
        node_id: AgentBrokerRaftNodeId,
    ) -> Option<&CertificateDer<'static>> {
        self.pinned_peer_certificates.get(&node_id)
    }

    #[must_use]
    pub(crate) fn is_pinned(&self, certificate: &CertificateDer<'_>) -> bool {
        self.pinned_peer_certificates
            .values()
            .any(|pinned| pinned == certificate)
    }
}

pub(crate) fn peer_server_name(
    node_id: AgentBrokerRaftNodeId,
) -> Result<ServerName<'static>, BrokerError> {
    ServerName::try_from(format!("node-{node_id}.agent-broker.internal"))
        .map_err(|_error| invalid_tls_configuration("cluster Raft TLS peer server name is invalid"))
}

fn node_certificate_path(directory: &Path, node_id: AgentBrokerRaftNodeId) -> PathBuf {
    directory.join(format!("node-{node_id}.pem"))
}

fn node_key_path(directory: &Path, node_id: AgentBrokerRaftNodeId) -> PathBuf {
    directory.join(format!("node-{node_id}-key.pem"))
}

pub(crate) fn read_certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, BrokerError> {
    let file = File::open(path).map_err(|_error| {
        invalid_tls_configuration("cluster Raft TLS certificate file is unavailable")
    })?;
    rustls_pemfile::certs(&mut BufReader::new(file))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_error| invalid_tls_configuration("cluster Raft TLS certificate PEM is invalid"))
}

fn read_private_key(path: &Path) -> Result<PrivateKeyDer<'static>, BrokerError> {
    let file = File::open(path).map_err(|_error| {
        invalid_tls_configuration("cluster Raft TLS identity key file is unavailable")
    })?;
    rustls_pemfile::private_key(&mut BufReader::new(file))
        .map_err(|_error| {
            invalid_tls_configuration("cluster Raft TLS identity key PEM is invalid")
        })?
        .ok_or_else(|| {
            invalid_tls_configuration("cluster Raft TLS identity key file contains no key")
        })
}

fn invalid_tls_configuration(message: &'static str) -> BrokerError {
    BrokerError::new(BrokerErrorCode::InvalidRequest, message)
}
