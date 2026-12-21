//! Managed renewal: bringing every running node onto the interconnect credentials the operator
//! wrote for it.
//!
//! A Nervix node reads its interconnect credentials, like every other file it was started with,
//! as it starts and again only when its process receives SIGHUP; it has no watcher of its own. The
//! operator renews a node's certificate in the credentials Secret (see `interconnect_tls`), and the
//! kubelet projects the renewed files into each pod on its own schedule. So on every reconcile the
//! operator finishes the renewal of each running node itself:
//!
//! 1. It reads the certificate the node presents on its interconnect listener. A node that presents
//!    the certificate the operator wrote for it is current, and the operator never signals it. A
//!    Secret update, the time that passed or a signal that was sent never stand in for this check.
//! 2. Otherwise it reads the public files of the renewal in the node's pod, the CA certificate and
//!    the node's certificate, and compares them with what it wrote. Until the kubelet projected
//!    them, a signal would make the node read the previous files, so the operator waits. It never
//!    reads the node's private key, which the kubelet projects in the same atomic swap.
//! 3. It reads which signals the pod's process 1, its Nervix server, catches. An earlier server
//!    image that does not catch SIGHUP reads its interconnect files on its own, and as process 1 it
//!    would ignore the signal anyway, so the operator does not signal it.
//! 4. It records the signal in the NervixCluster's status, for the pod's UID and the SHA-256
//!    fingerprint of the certificate, and only then sends the pod's process 1 SIGHUP. A repeated
//!    reconcile or a restarted operator reads the record, so the operator never signals the same
//!    pod for the same certificate again within a minute.
//!
//! A later reconcile reads the certificate the node presents again. A node that still presents
//! another certificate a minute after its signal did not adopt it: a node refuses a whole reload
//! when any file it reads is invalid, and logs why. The operator reports the node and signals it
//! again, at most once a minute, so the node adopts the renewal once whatever made it refuse is
//! corrected. A replaced pod reads the projected files as it starts, so a record speaks only for
//! the pod incarnation and the certificate it names.

use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    sync::{Arc, OnceLock},
    time::Duration,
};

use k8s_openapi::{
    api::core::v1::{Pod, Secret},
    apimachinery::pkg::apis::meta::v1::{Condition, Time},
    jiff::{SignedDuration, Timestamp},
};
use kube::Api;
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{
        CryptoProvider, WebPkiSupportedAlgorithms,
        ring::{cipher_suite, default_provider, kx_group},
    },
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use thiserror::Error;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tracing::{debug, info, warn};

use crate::{
    api::{CredentialReload, NervixCluster},
    interconnect_tls::{CredentialsError, NodePublicCredentials},
    manifests,
    pod_exec::{ExecError, NodeContainer},
};

/// The condition reporting whether every running node presents the certificate the operator wrote
/// for it.
pub const CONDITION_TYPE: &str = "InterconnectCredentialsCurrent";
/// How soon the operator reconciles again while a node does not present its certificate yet.
pub const PENDING_REQUEUE: Duration = Duration::from_secs(10);
/// How long the operator waits for a node it signalled to present its certificate before it reports
/// that the node did not adopt it and signals it again.
const RESIGNAL_INTERVAL: SignedDuration = SignedDuration::from_secs(60);
/// How long connecting to a node's interconnect listener and reading its certificate may take.
const PROBE_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one command in a node's container may take.
const EXEC_TIMEOUT: Duration = Duration::from_secs(30);
/// The application protocol the interconnect negotiates.
const INTERCONNECT_ALPN: &[u8] = b"h2";
/// The status of the container's process 1, its Nervix server, with the signals it catches.
const SERVER_PROCESS_STATUS: &str = "/proc/1/status";
/// Sends SIGHUP to the container's process 1. `kill` is the shell's own, so the image needs no
/// other program.
const RELOAD_SIGNAL_SCRIPT: &str = "kill -HUP 1";

/// What the operator does in the Nervix container of a node's pod.
pub(crate) trait PodShell {
    /// What the file at `path` holds, or `None` when the container could not read all of it.
    async fn read_file(&self, pod: &str, path: &str) -> Result<Option<Vec<u8>>, ExecError>;

    /// Sends SIGHUP to the container's process 1, its Nervix server.
    async fn send_reload_signal(&self, pod: &str) -> Result<(), SignalError>;
}

#[derive(Debug, Error)]
pub enum SignalError {
    #[error(transparent)]
    Exec(#[from] ExecError),
    #[error("kill -HUP 1 in pod {pod} exited with an error: {output}")]
    Refused { pod: String, output: String },
}

/// The node containers of one namespace, reached through the Kubernetes exec API.
pub struct NodeContainers {
    pods: Api<Pod>,
}

impl NodeContainers {
    pub fn new(pods: Api<Pod>) -> Self {
        Self { pods }
    }

    fn container(&self, pod: &str) -> NodeContainer {
        NodeContainer::new(self.pods.clone(), pod.to_string())
    }
}

impl PodShell for NodeContainers {
    async fn read_file(&self, pod: &str, path: &str) -> Result<Option<Vec<u8>>, ExecError> {
        let command = vec!["cat".to_string(), path.to_string()];
        let output = self
            .container(pod)
            .run("cat", command, EXEC_TIMEOUT)
            .await?;
        if !output.succeeded || !output.stdout.complete {
            return Ok(None);
        }
        Ok(Some(output.stdout.kept))
    }

    async fn send_reload_signal(&self, pod: &str) -> Result<(), SignalError> {
        let command = vec![
            "/bin/sh".to_string(),
            "-c".to_string(),
            RELOAD_SIGNAL_SCRIPT.to_string(),
        ];
        let output = self
            .container(pod)
            .run("kill", command, EXEC_TIMEOUT)
            .await?;
        if output.succeeded {
            return Ok(());
        }
        Err(SignalError::Refused {
            pod: pod.to_string(),
            output: output.stderr.text().trim().to_string(),
        })
    }
}

/// Reads the certificate a node presents on its interconnect listener.
pub(crate) trait InterconnectListeners {
    /// The DER encoding of the end-entity certificate the listener at `address` presents.
    async fn presented_certificate(&self, address: SocketAddr) -> Result<Vec<u8>, ProbeError>;
}

#[derive(Debug, Error)]
pub enum ProbeError {
    #[error("the probe cannot offer TLS 1.3: {0}")]
    Configuration(#[source] rustls::Error),
    #[error("could not connect to {address}: {source}")]
    Connect {
        address: SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("{address} ended the TLS handshake before it presented a certificate: {source}")]
    Handshake {
        address: SocketAddr,
        #[source]
        source: std::io::Error,
    },
    #[error("{address} completed a TLS handshake without presenting a certificate")]
    NoCertificate { address: SocketAddr },
    #[error("{address} presented no certificate within {timeout:?}")]
    TimedOut {
        address: SocketAddr,
        timeout: Duration,
    },
}

/// Reads the certificate a node presents with a TLS 1.3 handshake, which it ends as soon as the
/// node presented its certificate. A node presents its certificate before its peer has to present
/// one, so the probe needs no credentials of its own, and the node never authenticates it.
pub struct TlsListenerProbe {
    provider: Arc<CryptoProvider>,
}

impl TlsListenerProbe {
    pub fn new() -> Self {
        let mut provider = default_provider();
        // The interconnect accepts only these suites, and these groups besides a post-quantum
        // hybrid that ring does not implement.
        provider.cipher_suites = vec![
            cipher_suite::TLS13_AES_256_GCM_SHA384,
            cipher_suite::TLS13_AES_128_GCM_SHA256,
        ];
        provider.kx_groups = vec![kx_group::SECP256R1, kx_group::SECP384R1];
        Self {
            provider: Arc::new(provider),
        }
    }

    async fn handshake(&self, address: SocketAddr) -> Result<Vec<u8>, ProbeError> {
        let recorder = Arc::new(PresentedCertificate {
            algorithms: self.provider.signature_verification_algorithms,
            presented: OnceLock::new(),
        });
        let mut config = ClientConfig::builder_with_provider(Arc::clone(&self.provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(ProbeError::Configuration)?
            .dangerous()
            .with_custom_certificate_verifier(recorder.clone())
            .with_no_client_auth();
        config.alpn_protocols = vec![INTERCONNECT_ALPN.to_vec()];
        let stream = TcpStream::connect(address)
            .await
            .map_err(|source| ProbeError::Connect { address, source })?;
        let handshake = TlsConnector::from(Arc::new(config))
            .connect(ServerName::from(address.ip()), stream)
            .await;
        if let Some(certificate) = recorder.presented.get() {
            return Ok(certificate.to_vec());
        }
        match handshake {
            Err(source) => Err(ProbeError::Handshake { address, source }),
            Ok(_) => Err(ProbeError::NoCertificate { address }),
        }
    }
}

impl InterconnectListeners for TlsListenerProbe {
    async fn presented_certificate(&self, address: SocketAddr) -> Result<Vec<u8>, ProbeError> {
        match tokio::time::timeout(PROBE_TIMEOUT, self.handshake(address)).await {
            Ok(presented) => presented,
            Err(_elapsed) => Err(ProbeError::TimedOut {
                address,
                timeout: PROBE_TIMEOUT,
            }),
        }
    }
}

/// Keeps the end-entity certificate a server presents and then refuses it, which ends the
/// handshake: the probe reads the certificate and never trusts the connection.
#[derive(Debug)]
struct PresentedCertificate {
    algorithms: WebPkiSupportedAlgorithms,
    presented: OnceLock<CertificateDer<'static>>,
}

impl ServerCertVerifier for PresentedCertificate {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        // One handshake verifies one server certificate, so nothing was kept before.
        let _ = self.presented.set(end_entity.clone().into_owned());
        Err(rustls::Error::InvalidCertificate(
            CertificateError::ApplicationVerificationFailure,
        ))
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, certificate, signature, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, certificate, signature, &self.algorithms)
    }

    /// The schemes the node may sign its handshake with: every scheme the provider verifies.
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

/// One node of a cluster, the pod that runs it, if any, and the credentials the operator wrote for
/// it.
pub(crate) struct NodeTarget {
    /// The Nervix node, such as node-1.
    node: String,
    pod: Option<NodePod>,
    intended: NodePublicCredentials,
    /// The SHA-256 fingerprint of the certificate the node should present.
    fingerprint: String,
}

/// What the operator needs to know about the pod that runs a node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct NodePod {
    name: String,
    uid: String,
    /// Where the node's interconnect listener is reached, when the pod runs a process the
    /// operator can check: it is running, has an IP and is not being deleted.
    listener: Option<SocketAddr>,
}

impl NodePod {
    /// The pod as the operator checks it, or `None` for a pod without a name or a UID, which the
    /// API server never returns.
    fn from_pod(pod: &Pod) -> Option<Self> {
        Some(Self {
            name: pod.metadata.name.clone()?,
            uid: pod.metadata.uid.clone()?,
            listener: listener_address(pod),
        })
    }
}

/// Where the interconnect listener of the node `pod` runs is reached, while the pod runs it.
fn listener_address(pod: &Pod) -> Option<SocketAddr> {
    if pod.metadata.deletion_timestamp.is_some() {
        return None;
    }
    let status = pod.status.as_ref()?;
    if status.phase.as_deref() != Some("Running") {
        return None;
    }
    let ip = status.pod_ip.as_deref()?.parse::<IpAddr>().ok()?;
    Some(SocketAddr::new(ip, manifests::INTERCONNECT_PORT))
}

/// Every node `cluster` runs, each with its pod among `pods` and the public part of the credentials
/// `secret`, the credentials Secret the operator applied, gives it.
pub(crate) fn targets(
    cluster: &NervixCluster,
    secret: &Secret,
    pods: &[Pod],
) -> Result<Vec<NodeTarget>, CredentialsError> {
    let mut pods_by_name = BTreeMap::new();
    for pod in pods {
        if let Some(name) = &pod.metadata.name {
            pods_by_name.insert(name.as_str(), pod);
        }
    }
    let mut targets = Vec::new();
    for ordinal in 0..cluster.spec.normalized_replicas() {
        let intended = NodePublicCredentials::from_secret(secret, ordinal)?;
        let pod_name = manifests::pod_name(cluster, ordinal);
        let pod = match pods_by_name.get(pod_name.as_str()) {
            Some(pod) => NodePod::from_pod(pod),
            None => None,
        };
        targets.push(NodeTarget {
            node: manifests::node_id(ordinal),
            pod,
            fingerprint: certificate_sha256(&intended.certificate_der),
            intended,
        });
    }
    Ok(targets)
}

/// The lowercase hex SHA-256 digest of a certificate's DER encoding.
pub(crate) fn certificate_sha256(der: &[u8]) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, der);
    data_encoding::HEXLOWER.encode(digest.as_ref())
}

/// Whether the process whose `/proc/<pid>/status` is `status` catches SIGHUP, or `None` when the
/// status has no readable `SigCgt` line.
///
/// `SigCgt` is a hexadecimal mask of the signals the process catches, in which signal `n` is bit
/// `n - 1`. SIGHUP is signal 1, so it is the lowest bit of the mask's last digit, whatever the
/// mask's width.
pub(crate) fn catches_sighup(status: &str) -> Option<bool> {
    for line in status.lines() {
        let Some(mask) = line.strip_prefix("SigCgt:") else {
            continue;
        };
        let mask = mask.trim();
        if mask.is_empty() || !mask.bytes().all(|digit| digit.is_ascii_hexdigit()) {
            return None;
        }
        let lowest = mask.chars().last()?.to_digit(16)?;
        return Some(lowest & 1 == 1);
    }
    None
}

/// What the operator found out about one node, in the order it looks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Finding {
    /// No pod of the node exists. A pod that starts later reads the projected files as it starts.
    NoPod,
    /// The pod with `uid` runs the node, and the operator found what `check` says.
    Pod { uid: String, check: Check },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Check {
    /// The pod runs no process the operator can check yet: it is not running, has no IP or is
    /// being deleted.
    NotRunning,
    /// The node presents its intended certificate.
    PresentsIntended,
    /// The operator could not read the certificate the node presents.
    PresentedUnread,
    /// The node presents another certificate, and its pod does not hold the intended files yet.
    ProjectionBehind,
    /// The node presents another certificate, and the operator could not read the files its pod
    /// holds.
    ProjectionUnread,
    /// The node presents another certificate, its pod holds the intended files, and its Nervix
    /// process does not catch SIGHUP: an earlier server image, which reads its files on its own.
    NoReloadHandler,
    /// The node presents another certificate, its pod holds the intended files, and the operator
    /// could not read which signals its process catches.
    HandlerUnread,
    /// The node presents another certificate, its pod holds the intended files, and its Nervix
    /// process catches SIGHUP.
    Reloadable,
}

/// Where one node stands with the credentials the operator wrote for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NodeState {
    /// No pod runs the node, so nothing waits for it.
    NoPod,
    /// The node presents its intended certificate.
    Current,
    /// The intended files have not reached the node's pod yet.
    AwaitingProjection(ProjectionWait),
    /// The node's pod holds the intended files, or runs no process yet, and the node does not
    /// present its intended certificate yet.
    AwaitingAdoption(AdoptionWait),
    /// The node did not present its intended certificate within a minute of a signal, so it refused
    /// or missed the reload. The operator signals it again at most once a minute.
    NotAdopted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProjectionWait {
    /// The pod holds other files.
    Behind,
    /// The operator could not read the files the pod holds.
    Unread,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AdoptionWait {
    /// The pod runs no process the operator can check yet.
    PodNotRunning,
    /// The operator could not read the certificate the node presents.
    CertificateUnread,
    /// The operator could not read which signals the node's process catches.
    HandlerUnread,
    /// The node's server image does not catch SIGHUP and reads its files on its own.
    ReadsOnItsOwn,
    /// The operator signalled the node.
    Signalled,
}

impl AdoptionWait {
    /// How the condition's message qualifies a node waiting so.
    fn qualifier(self) -> &'static str {
        match self {
            AdoptionWait::PodNotRunning => "pod not running",
            AdoptionWait::CertificateUnread => "presented certificate unreadable",
            AdoptionWait::HandlerUnread => "server process unreadable",
            AdoptionWait::ReadsOnItsOwn => "server image reloads its files on its own",
            AdoptionWait::Signalled => "signalled",
        }
    }
}

impl NodeState {
    /// Whether the operator waits for the node to present its intended certificate.
    fn pending(self) -> bool {
        match self {
            NodeState::NoPod | NodeState::Current => false,
            NodeState::AwaitingProjection(_)
            | NodeState::AwaitingAdoption(_)
            | NodeState::NotAdopted => true,
        }
    }
}

/// What the operator does about one node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Decision {
    pub state: NodeState,
    /// Whether the operator sends the node's process SIGHUP now.
    pub signal: bool,
    /// The record the status keeps for the node.
    pub record: Option<CredentialReload>,
}

/// What the operator does about `node`, given what it found, the fingerprint of the certificate the
/// node should present, the record the status kept for the node and the time.
pub(crate) fn decide(
    node: &str,
    finding: &Finding,
    intended: &str,
    previous: Option<&CredentialReload>,
    now: Timestamp,
) -> Decision {
    let Finding::Pod { uid, check } = finding else {
        return Decision {
            state: NodeState::NoPod,
            signal: false,
            record: None,
        };
    };
    // A record speaks only for the pod incarnation and the certificate it was made for.
    let previous =
        previous.filter(|record| record.pod_uid == *uid && record.certificate_sha256 == intended);
    // A node signalled again did not adopt an earlier signal, until it presents its certificate.
    let not_adopted = previous.is_some_and(|record| record.signals > 1);
    let waiting = |state| Decision {
        state: if not_adopted {
            NodeState::NotAdopted
        } else {
            state
        },
        signal: false,
        record: previous.cloned(),
    };
    match check {
        Check::PresentsIntended => Decision {
            state: NodeState::Current,
            signal: false,
            record: None,
        },
        Check::NotRunning => waiting(NodeState::AwaitingAdoption(AdoptionWait::PodNotRunning)),
        Check::PresentedUnread => {
            waiting(NodeState::AwaitingAdoption(AdoptionWait::CertificateUnread))
        }
        Check::ProjectionBehind => waiting(NodeState::AwaitingProjection(ProjectionWait::Behind)),
        Check::ProjectionUnread => waiting(NodeState::AwaitingProjection(ProjectionWait::Unread)),
        Check::NoReloadHandler => waiting(NodeState::AwaitingAdoption(AdoptionWait::ReadsOnItsOwn)),
        Check::HandlerUnread => waiting(NodeState::AwaitingAdoption(AdoptionWait::HandlerUnread)),
        Check::Reloadable => {
            let Some(previous) = previous else {
                return Decision {
                    state: NodeState::AwaitingAdoption(AdoptionWait::Signalled),
                    signal: true,
                    record: Some(CredentialReload {
                        node: node.to_string(),
                        pod_uid: uid.clone(),
                        certificate_sha256: intended.to_string(),
                        signaled_at: Time(now),
                        signals: 1,
                    }),
                };
            };
            if now.duration_since(previous.signaled_at.0) < RESIGNAL_INTERVAL {
                return waiting(NodeState::AwaitingAdoption(AdoptionWait::Signalled));
            }
            Decision {
                state: NodeState::NotAdopted,
                signal: true,
                record: Some(CredentialReload {
                    signaled_at: Time(now),
                    // A count of signals at most a minute apart cannot reach the maximum.
                    signals: previous.signals.saturating_add(1),
                    ..previous.clone()
                }),
            }
        }
    }
}

/// What the operator found out about one node and what it does about it.
struct PlannedNode {
    node: String,
    /// The pod that runs the node, if any.
    pod: Option<String>,
    fingerprint: String,
    decision: Decision,
}

/// What the operator does about every node in one reconcile.
pub(crate) struct ReloadPlan {
    nodes: Vec<PlannedNode>,
}

/// Checks every node in `targets` and decides what to do about it, given the records the status
/// kept and the time. Sends no signal.
pub(crate) async fn plan(
    shell: &impl PodShell,
    listeners: &impl InterconnectListeners,
    targets: &[NodeTarget],
    recorded: &[CredentialReload],
    now: Timestamp,
) -> ReloadPlan {
    let findings = futures::future::join_all(
        targets
            .iter()
            .map(|target| observe(shell, listeners, target)),
    )
    .await;
    let mut records = BTreeMap::new();
    for record in recorded {
        records.insert(record.node.as_str(), record);
    }
    let mut nodes = Vec::new();
    let mut reading_on_their_own = Vec::new();
    for (target, finding) in targets.iter().zip(findings) {
        let previous = records.get(target.node.as_str()).copied();
        let decision = decide(&target.node, &finding, &target.fingerprint, previous, now);
        if previous.is_some() && decision.state == NodeState::Current {
            info!(
                node = %target.node,
                certificate_sha256 = %target.fingerprint,
                "the node presents its renewed interconnect certificate"
            );
        }
        if decision.state == NodeState::AwaitingAdoption(AdoptionWait::ReadsOnItsOwn) {
            reading_on_their_own.push(target.node.as_str());
        }
        nodes.push(PlannedNode {
            node: target.node.clone(),
            pod: target.pod.as_ref().map(|pod| pod.name.clone()),
            fingerprint: target.fingerprint.clone(),
            decision,
        });
    }
    if !reading_on_their_own.is_empty() {
        info!(
            nodes = %reading_on_their_own.join(", "),
            "the server image of these nodes catches no SIGHUP and reads its interconnect \
             credentials on its own, so the operator does not signal it"
        );
    }
    ReloadPlan { nodes }
}

/// What the operator finds out about `target`, reading no more than it needs.
async fn observe(
    shell: &impl PodShell,
    listeners: &impl InterconnectListeners,
    target: &NodeTarget,
) -> Finding {
    let Some(pod) = &target.pod else {
        return Finding::NoPod;
    };
    let check = check_pod(shell, listeners, target, pod).await;
    Finding::Pod {
        uid: pod.uid.clone(),
        check,
    }
}

/// What the operator finds out about the pod that runs `target`.
async fn check_pod(
    shell: &impl PodShell,
    listeners: &impl InterconnectListeners,
    target: &NodeTarget,
    pod: &NodePod,
) -> Check {
    let node = target.node.as_str();
    let Some(listener) = pod.listener else {
        return Check::NotRunning;
    };
    let presented = match listeners.presented_certificate(listener).await {
        Ok(presented) => presented,
        Err(error) => {
            debug!(node, pod = %pod.name, %error, "could not read the interconnect certificate the node presents");
            return Check::PresentedUnread;
        }
    };
    if presented == target.intended.certificate_der {
        return Check::PresentsIntended;
    }
    for file in &target.intended.files {
        match shell.read_file(&pod.name, &file.path).await {
            Ok(Some(contents)) if contents == file.contents => {}
            Ok(_) => {
                debug!(node, pod = %pod.name, path = %file.path, "the renewed interconnect file has not reached the pod yet");
                return Check::ProjectionBehind;
            }
            Err(error) => {
                debug!(node, pod = %pod.name, path = %file.path, %error, "could not read an interconnect file in the pod");
                return Check::ProjectionUnread;
            }
        }
    }
    let status = match shell.read_file(&pod.name, SERVER_PROCESS_STATUS).await {
        Ok(Some(status)) => String::from_utf8_lossy(&status).into_owned(),
        Ok(None) => {
            debug!(node, pod = %pod.name, "could not read the status of the node's server process");
            return Check::HandlerUnread;
        }
        Err(error) => {
            debug!(node, pod = %pod.name, %error, "could not read the status of the node's server process");
            return Check::HandlerUnread;
        }
    };
    match catches_sighup(&status) {
        Some(true) => Check::Reloadable,
        Some(false) => Check::NoReloadHandler,
        None => {
            debug!(node, pod = %pod.name, "the status of the node's server process has no signal mask");
            Check::HandlerUnread
        }
    }
}

impl ReloadPlan {
    /// Whether the plan signals a node.
    pub(crate) fn signals(&self) -> bool {
        self.nodes.iter().any(|node| node.decision.signal)
    }

    /// The records the status keeps once the plan's signals are sent.
    pub(crate) fn records(&self) -> Vec<CredentialReload> {
        let mut records = Vec::new();
        for node in &self.nodes {
            if let Some(record) = &node.decision.record {
                records.push(record.clone());
            }
        }
        records
    }

    /// Sends every planned signal. Call it once the status keeps the plan's records, so that no
    /// signal goes unrecorded.
    pub(crate) async fn signal(self, shell: &impl PodShell) -> CredentialsReport {
        let records = self.records();
        futures::future::join_all(
            self.nodes
                .iter()
                .filter(|node| node.decision.signal)
                .map(|node| send_signal(shell, node)),
        )
        .await;
        let mut nodes = Vec::new();
        for node in self.nodes {
            nodes.push(NodeReport {
                node: node.node,
                state: node.decision.state,
            });
        }
        CredentialsReport {
            nodes: Some(nodes),
            records,
        }
    }
}

async fn send_signal(shell: &impl PodShell, node: &PlannedNode) {
    let Some(pod) = &node.pod else {
        // Only a node whose pod runs is signalled.
        return;
    };
    let signals = match &node.decision.record {
        Some(record) => record.signals,
        None => 0,
    };
    if node.decision.state == NodeState::NotAdopted {
        warn!(
            node = %node.node,
            pod = %pod,
            certificate_sha256 = %node.fingerprint,
            signals,
            "the node still does not present its renewed interconnect certificate a minute after \
             SIGHUP, so it refused or missed the reload; its log names any file it refused. \
             Signalling it again"
        );
    }
    match shell.send_reload_signal(pod).await {
        Ok(()) => info!(
            node = %node.node,
            pod = %pod,
            certificate_sha256 = %node.fingerprint,
            signals,
            "sent SIGHUP so that the node loads its renewed interconnect credentials"
        ),
        Err(error) => warn!(
            node = %node.node,
            pod = %pod,
            %error,
            "could not send SIGHUP to the node; the operator tries again in a minute"
        ),
    }
}

/// Where one node stands.
struct NodeReport {
    node: String,
    state: NodeState,
}

/// Where every node stands with the credentials the operator wrote for it, and the records the
/// status keeps.
pub(crate) struct CredentialsReport {
    /// Where every node stands, or `None` when the operator could not list the cluster's pods and
    /// checked no node.
    nodes: Option<Vec<NodeReport>>,
    records: Vec<CredentialReload>,
}

/// What the condition reports.
struct ConditionState {
    status: &'static str,
    reason: &'static str,
    message: String,
}

#[cfg(test)]
impl CredentialsReport {
    /// A report of the one node `node`, in `state`, whose status keeps `records`.
    pub(crate) fn of_node(node: &str, state: NodeState, records: Vec<CredentialReload>) -> Self {
        Self {
            nodes: Some(vec![NodeReport {
                node: node.to_string(),
                state,
            }]),
            records,
        }
    }
}

impl CredentialsReport {
    /// A report that checked no node because the operator could not list the cluster's pods. The
    /// status keeps `records`, the records it kept, since nothing was learned about them.
    pub(crate) fn unverified(records: Vec<CredentialReload>) -> Self {
        Self {
            nodes: None,
            records,
        }
    }

    /// The records the status keeps.
    pub(crate) fn records(&self) -> &[CredentialReload] {
        &self.records
    }

    /// Whether a node with a pod does not present its intended certificate yet, so that the
    /// operator looks again soon.
    pub(crate) fn pending(&self) -> bool {
        let Some(nodes) = &self.nodes else {
            return false;
        };
        nodes.iter().any(|node| node.state.pending())
    }

    /// The `InterconnectCredentialsCurrent` condition, whose transition time moves only when its
    /// status changes.
    pub(crate) fn condition(
        &self,
        previous: &[Condition],
        generation: Option<i64>,
        now: Time,
    ) -> Condition {
        let state = match &self.nodes {
            Some(nodes) => Self::checked(nodes),
            None => ConditionState {
                status: "Unknown",
                reason: "Unverified",
                message: "The operator could not list the pods of the cluster, so it checked no \
                          node."
                    .to_string(),
            },
        };
        let mut last_transition_time = now;
        for condition in previous {
            if condition.type_ == CONDITION_TYPE && condition.status == state.status {
                last_transition_time = condition.last_transition_time.clone();
            }
        }
        Condition {
            type_: CONDITION_TYPE.to_string(),
            status: state.status.to_string(),
            reason: state.reason.to_string(),
            message: state.message,
            observed_generation: generation,
            last_transition_time,
        }
    }

    /// What the condition reports about the checked `nodes`: the most pressing state names the
    /// reason, and the message names every node that waits.
    fn checked(nodes: &[NodeReport]) -> ConditionState {
        let mut not_adopted = Vec::new();
        let mut awaiting_adoption = Vec::new();
        let mut awaiting_projection = Vec::new();
        for node in nodes {
            match node.state {
                NodeState::NoPod | NodeState::Current => {}
                NodeState::NotAdopted => not_adopted.push(node.node.clone()),
                NodeState::AwaitingAdoption(wait) => {
                    awaiting_adoption.push(format!("{} ({})", node.node, wait.qualifier()));
                }
                NodeState::AwaitingProjection(ProjectionWait::Behind) => {
                    awaiting_projection.push(node.node.clone());
                }
                NodeState::AwaitingProjection(ProjectionWait::Unread) => {
                    awaiting_projection.push(format!("{} (files unreadable)", node.node));
                }
            }
        }
        let mut message = Vec::new();
        if !not_adopted.is_empty() {
            message.push(format!(
                "Not adopted a minute after SIGHUP, signalled again at most once a minute: {}.",
                not_adopted.join(", ")
            ));
        }
        if !awaiting_adoption.is_empty() {
            message.push(format!(
                "Awaiting adoption: {}.",
                awaiting_adoption.join(", ")
            ));
        }
        if !awaiting_projection.is_empty() {
            message.push(format!(
                "Awaiting the renewed files in the pods of: {}.",
                awaiting_projection.join(", ")
            ));
        }
        let (status, reason) = if !not_adopted.is_empty() {
            ("False", "NotAdopted")
        } else if !awaiting_adoption.is_empty() {
            ("False", "AwaitingAdoption")
        } else if !awaiting_projection.is_empty() {
            ("False", "AwaitingProjection")
        } else {
            message.push(
                "Every running node presents the interconnect certificate the operator wrote for \
                 it."
                .to_string(),
            );
            ("True", "Current")
        };
        ConditionState {
            status,
            reason,
            message: message.join(" "),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, collections::BTreeMap, io};

    use k8s_openapi::{
        api::core::v1::PodStatus,
        apimachinery::pkg::apis::meta::v1::{ObjectMeta, Time},
    };
    use rustls::{
        RootCertStore, ServerConfig,
        pki_types::{PrivateKeyDer, pem::PemObject},
        server::WebPkiClientVerifier,
    };
    use time::OffsetDateTime;
    use tokio::{io::AsyncWriteExt, net::TcpListener};
    use tokio_rustls::TlsAcceptor;

    use crate::{
        api::NervixClusterSpec,
        interconnect_tls::{ClusterAuthority, ProjectedFile},
    };

    use super::*;

    const RENEWED_DER: &[u8] = b"the renewed certificate";
    const PREVIOUS_DER: &[u8] = b"the previous certificate";
    const AUTHORITY_PEM: &[u8] = b"the CA certificate";
    const RENEWED_PEM: &[u8] = b"the renewed certificate, PEM-encoded";
    const PREVIOUS_PEM: &[u8] = b"the previous certificate, PEM-encoded";
    /// What a server that registered SIGINT, SIGTERM and SIGHUP reports.
    const WITH_RELOAD_HANDLER: &str = "0000000000004003";
    /// What an earlier server, which registered only SIGINT and SIGTERM, reports.
    const WITHOUT_RELOAD_HANDLER: &str = "0000000000004002";

    /// Which files of a renewal a fake pod holds.
    #[derive(Clone, Copy)]
    enum Projection {
        Renewed,
        Previous,
    }

    /// A node container that holds files and records what the operator does in it.
    struct FakePod {
        files: BTreeMap<String, Vec<u8>>,
    }

    /// Node containers that answer from fake pods and record every read and signal. A pod it does
    /// not know fails every command.
    #[derive(Default)]
    struct FakeShell {
        pods: BTreeMap<String, FakePod>,
        reads: RefCell<Vec<String>>,
        signals: RefCell<Vec<String>>,
    }

    impl FakeShell {
        /// Adds the pod of `node` holding `projection` and running a process that catches the
        /// signals in `caught`.
        fn with_pod(mut self, pod: &str, node: &str, projection: Projection, caught: &str) -> Self {
            let certificate = match projection {
                Projection::Renewed => RENEWED_PEM,
                Projection::Previous => PREVIOUS_PEM,
            };
            let files = BTreeMap::from([
                (
                    "/etc/nervix/interconnect/ca.pem".to_string(),
                    AUTHORITY_PEM.to_vec(),
                ),
                (
                    format!("/etc/nervix/interconnect/{node}.crt"),
                    certificate.to_vec(),
                ),
                (
                    SERVER_PROCESS_STATUS.to_string(),
                    format!("Name:\tnervix-server\nSigQ:\t0/63432\nSigCgt:\t{caught}\n")
                        .into_bytes(),
                ),
            ]);
            self.pods.insert(pod.to_string(), FakePod { files });
            self
        }

        fn reads(&self) -> Vec<String> {
            self.reads.borrow().clone()
        }

        fn signals(&self) -> Vec<String> {
            self.signals.borrow().clone()
        }
    }

    impl PodShell for FakeShell {
        async fn read_file(&self, pod: &str, path: &str) -> Result<Option<Vec<u8>>, ExecError> {
            self.reads.borrow_mut().push(format!("{pod}:{path}"));
            let Some(fake) = self.pods.get(pod) else {
                return Err(ExecError::TimedOut {
                    program: "cat",
                    pod: pod.to_string(),
                    timeout: EXEC_TIMEOUT,
                });
            };
            Ok(fake.files.get(path).cloned())
        }

        async fn send_reload_signal(&self, pod: &str) -> Result<(), SignalError> {
            self.signals.borrow_mut().push(pod.to_string());
            Ok(())
        }
    }

    /// Interconnect listeners that present the certificates they were given; any other address
    /// refuses the connection.
    #[derive(Default)]
    struct FakeListeners {
        presented: BTreeMap<SocketAddr, Vec<u8>>,
    }

    impl FakeListeners {
        fn presenting(mut self, pod: &NodePod, certificate: &[u8]) -> Self {
            let address = pod.listener.expect("the pod runs its node");
            self.presented.insert(address, certificate.to_vec());
            self
        }
    }

    impl InterconnectListeners for FakeListeners {
        async fn presented_certificate(&self, address: SocketAddr) -> Result<Vec<u8>, ProbeError> {
            match self.presented.get(&address) {
                Some(certificate) => Ok(certificate.clone()),
                None => Err(ProbeError::Connect {
                    address,
                    source: io::Error::from(io::ErrorKind::ConnectionRefused),
                }),
            }
        }
    }

    /// The running pod with `index` and `uid`.
    fn running_pod(index: u8, uid: &str) -> NodePod {
        NodePod {
            name: format!("nervix-{index}"),
            uid: uid.to_string(),
            listener: Some(SocketAddr::from(([10, 0, 0, index], 47395))),
        }
    }

    /// The node `node`, run by `pod`, whose renewed certificate is `RENEWED_DER`.
    fn target(node: &str, pod: Option<NodePod>) -> NodeTarget {
        NodeTarget {
            node: node.to_string(),
            pod,
            intended: NodePublicCredentials {
                files: vec![
                    ProjectedFile {
                        path: "/etc/nervix/interconnect/ca.pem".to_string(),
                        contents: AUTHORITY_PEM.to_vec(),
                    },
                    ProjectedFile {
                        path: format!("/etc/nervix/interconnect/{node}.crt"),
                        contents: RENEWED_PEM.to_vec(),
                    },
                ],
                certificate_der: RENEWED_DER.to_vec(),
            },
            fingerprint: certificate_sha256(RENEWED_DER),
        }
    }

    fn at(second: i64) -> Timestamp {
        Timestamp::from_second(second).expect("a valid timestamp")
    }

    fn record(node: &str, pod_uid: &str, signaled_at: i64, signals: i32) -> CredentialReload {
        CredentialReload {
            node: node.to_string(),
            pod_uid: pod_uid.to_string(),
            certificate_sha256: certificate_sha256(RENEWED_DER),
            signaled_at: Time(at(signaled_at)),
            signals,
        }
    }

    fn states(report: &CredentialsReport) -> Vec<(String, NodeState)> {
        let nodes = report.nodes.as_ref().expect("the report checked the nodes");
        nodes
            .iter()
            .map(|node| (node.node.clone(), node.state))
            .collect()
    }

    fn condition_of(report: &CredentialsReport) -> Condition {
        report.condition(&[], Some(1), Time(at(1_000)))
    }

    #[tokio::test]
    async fn a_node_that_presents_its_certificate_is_never_read_or_signalled() {
        let pod = running_pod(0, "uid-0");
        let targets = [target("node-1", Some(pod.clone()))];
        let shell = FakeShell::default();
        let listeners = FakeListeners::default().presenting(&pod, RENEWED_DER);

        let plan = plan(&shell, &listeners, &targets, &[], at(1_000)).await;
        assert!(!plan.signals());
        let report = plan.signal(&shell).await;

        assert_eq!(
            states(&report),
            vec![("node-1".to_string(), NodeState::Current)]
        );
        assert!(shell.reads().is_empty());
        assert!(shell.signals().is_empty());
        assert!(report.records().is_empty());
        assert!(!report.pending());
        let condition = condition_of(&report);
        assert_eq!(condition.type_, "InterconnectCredentialsCurrent");
        assert_eq!(condition.status, "True");
        assert_eq!(condition.reason, "Current");
    }

    #[tokio::test]
    async fn each_pod_is_signalled_once_its_own_projection_holds_the_renewed_files() {
        let first = running_pod(0, "uid-0");
        let second = running_pod(1, "uid-1");
        let targets = [
            target("node-1", Some(first.clone())),
            target("node-2", Some(second.clone())),
        ];
        let shell = FakeShell::default()
            .with_pod(
                "nervix-0",
                "node-1",
                Projection::Renewed,
                WITH_RELOAD_HANDLER,
            )
            .with_pod(
                "nervix-1",
                "node-2",
                Projection::Previous,
                WITH_RELOAD_HANDLER,
            );
        let listeners = FakeListeners::default()
            .presenting(&first, PREVIOUS_DER)
            .presenting(&second, PREVIOUS_DER);

        let plan = plan(&shell, &listeners, &targets, &[], at(1_000)).await;
        assert!(plan.signals());
        assert_eq!(plan.records(), vec![record("node-1", "uid-0", 1_000, 1)]);
        assert!(shell.signals().is_empty(), "planning sends no signal");
        let report = plan.signal(&shell).await;

        assert_eq!(shell.signals(), vec!["nervix-0".to_string()]);
        assert_eq!(
            states(&report),
            vec![
                (
                    "node-1".to_string(),
                    NodeState::AwaitingAdoption(AdoptionWait::Signalled)
                ),
                (
                    "node-2".to_string(),
                    NodeState::AwaitingProjection(ProjectionWait::Behind)
                ),
            ]
        );
        assert!(report.pending());
        let condition = condition_of(&report);
        assert_eq!(condition.status, "False");
        assert_eq!(condition.reason, "AwaitingAdoption");
        assert_eq!(
            condition.message,
            "Awaiting adoption: node-1 (signalled). Awaiting the renewed files in the pods of: \
             node-2."
        );
        // The private key is never read.
        assert!(shell.reads().iter().all(|read| !read.ends_with(".key")));
    }

    #[tokio::test]
    async fn an_earlier_server_image_without_a_reload_handler_is_never_signalled() {
        let pod = running_pod(0, "uid-0");
        let targets = [target("node-1", Some(pod.clone()))];
        let shell = FakeShell::default().with_pod(
            "nervix-0",
            "node-1",
            Projection::Renewed,
            WITHOUT_RELOAD_HANDLER,
        );
        let listeners = FakeListeners::default().presenting(&pod, PREVIOUS_DER);

        let plan = plan(&shell, &listeners, &targets, &[], at(1_000)).await;
        assert!(!plan.signals());
        let report = plan.signal(&shell).await;

        assert!(shell.signals().is_empty());
        assert!(report.records().is_empty());
        assert_eq!(
            states(&report),
            vec![(
                "node-1".to_string(),
                NodeState::AwaitingAdoption(AdoptionWait::ReadsOnItsOwn)
            )]
        );
        assert!(report.pending());
        assert_eq!(
            condition_of(&report).message,
            "Awaiting adoption: node-1 (server image reloads its files on its own)."
        );
    }

    #[tokio::test]
    async fn a_signalled_pod_is_not_signalled_again_for_the_same_certificate_within_a_minute() {
        let pod = running_pod(0, "uid-0");
        let targets = [target("node-1", Some(pod.clone()))];
        let shell = FakeShell::default().with_pod(
            "nervix-0",
            "node-1",
            Projection::Renewed,
            WITH_RELOAD_HANDLER,
        );
        let listeners = FakeListeners::default().presenting(&pod, PREVIOUS_DER);

        let first = plan(&shell, &listeners, &targets, &[], at(1_000)).await;
        let recorded = first.records();
        first.signal(&shell).await;
        // A repeated reconcile, or one by a restarted operator, finds the record in the status.
        let repeated = plan(&shell, &listeners, &targets, &recorded, at(1_059)).await;
        assert!(!repeated.signals());
        let report = repeated.signal(&shell).await;

        assert_eq!(shell.signals(), vec!["nervix-0".to_string()]);
        assert_eq!(report.records(), recorded.as_slice());
        assert_eq!(
            states(&report),
            vec![(
                "node-1".to_string(),
                NodeState::AwaitingAdoption(AdoptionWait::Signalled)
            )]
        );
    }

    #[tokio::test]
    async fn a_node_still_presenting_another_certificate_a_minute_after_its_signal_is_reported_and_signalled_again()
     {
        let pod = running_pod(0, "uid-0");
        let targets = [target("node-1", Some(pod.clone()))];
        let shell = FakeShell::default().with_pod(
            "nervix-0",
            "node-1",
            Projection::Renewed,
            WITH_RELOAD_HANDLER,
        );
        let listeners = FakeListeners::default().presenting(&pod, PREVIOUS_DER);
        let recorded = [record("node-1", "uid-0", 1_000, 1)];

        let again = plan(&shell, &listeners, &targets, &recorded, at(1_060)).await;
        assert_eq!(again.records(), vec![record("node-1", "uid-0", 1_060, 2)]);
        let report = again.signal(&shell).await;

        assert_eq!(shell.signals(), vec!["nervix-0".to_string()]);
        assert_eq!(
            states(&report),
            vec![("node-1".to_string(), NodeState::NotAdopted)]
        );
        let condition = condition_of(&report);
        assert_eq!(condition.status, "False");
        assert_eq!(condition.reason, "NotAdopted");
        assert!(condition.message.contains("node-1"));

        // The report stays until the node presents its certificate, between signals too.
        let between = plan(&shell, &listeners, &targets, &report.records, at(1_070)).await;
        assert!(!between.signals());
        let report = between.signal(&shell).await;
        assert_eq!(shell.signals().len(), 1);
        assert_eq!(
            states(&report),
            vec![("node-1".to_string(), NodeState::NotAdopted)]
        );
    }

    #[tokio::test]
    async fn a_node_that_presents_its_certificate_after_a_signal_is_current_and_its_record_cleared()
    {
        let pod = running_pod(0, "uid-0");
        let targets = [target("node-1", Some(pod.clone()))];
        let shell = FakeShell::default();
        let listeners = FakeListeners::default().presenting(&pod, RENEWED_DER);
        let recorded = [record("node-1", "uid-0", 1_000, 2)];

        let plan = plan(&shell, &listeners, &targets, &recorded, at(1_005)).await;
        let report = plan.signal(&shell).await;

        assert!(shell.signals().is_empty());
        assert!(report.records().is_empty());
        assert_eq!(
            states(&report),
            vec![("node-1".to_string(), NodeState::Current)]
        );
        assert_eq!(condition_of(&report).status, "True");
    }

    #[tokio::test]
    async fn a_replaced_pod_or_a_newer_certificate_starts_a_new_renewal() {
        let pod = running_pod(0, "uid-replacement");
        let targets = [target("node-1", Some(pod.clone()))];
        let shell = FakeShell::default().with_pod(
            "nervix-0",
            "node-1",
            Projection::Renewed,
            WITH_RELOAD_HANDLER,
        );
        let listeners = FakeListeners::default().presenting(&pod, PREVIOUS_DER);
        let mut older_certificate = record("node-1", "uid-replacement", 1_000, 3);
        older_certificate.certificate_sha256 = certificate_sha256(PREVIOUS_DER);

        for previous in [
            record("node-1", "uid-replaced", 1_000, 3),
            older_certificate,
        ] {
            let plan = plan(&shell, &listeners, &targets, &[previous], at(1_010)).await;

            assert_eq!(
                plan.records(),
                vec![record("node-1", "uid-replacement", 1_010, 1)]
            );
            let report = plan.signal(&shell).await;
            assert_eq!(
                states(&report),
                vec![(
                    "node-1".to_string(),
                    NodeState::AwaitingAdoption(AdoptionWait::Signalled)
                )]
            );
        }
        assert_eq!(shell.signals().len(), 2);
    }

    #[tokio::test]
    async fn only_a_pod_that_exists_without_running_its_node_is_waited_for() {
        let starting = NodePod {
            listener: None,
            ..running_pod(0, "uid-0")
        };
        let targets = [target("node-1", Some(starting)), target("node-2", None)];
        let shell = FakeShell::default();
        let listeners = FakeListeners::default();

        let plan = plan(&shell, &listeners, &targets, &[], at(1_000)).await;
        let report = plan.signal(&shell).await;

        assert_eq!(
            states(&report),
            vec![
                (
                    "node-1".to_string(),
                    NodeState::AwaitingAdoption(AdoptionWait::PodNotRunning)
                ),
                ("node-2".to_string(), NodeState::NoPod),
            ]
        );
        assert!(report.pending());
        assert!(shell.reads().is_empty());

        let only_missing = [target("node-2", None)];
        let report = plan_and_signal(&shell, &listeners, &only_missing).await;
        assert!(!report.pending());
        assert_eq!(condition_of(&report).status, "True");
    }

    async fn plan_and_signal(
        shell: &FakeShell,
        listeners: &FakeListeners,
        targets: &[NodeTarget],
    ) -> CredentialsReport {
        plan(shell, listeners, targets, &[], at(1_000))
            .await
            .signal(shell)
            .await
    }

    #[tokio::test]
    async fn a_node_whose_certificate_cannot_be_read_is_waited_for_and_never_signalled() {
        let pod = running_pod(0, "uid-0");
        let targets = [target("node-1", Some(pod))];
        let shell = FakeShell::default().with_pod(
            "nervix-0",
            "node-1",
            Projection::Renewed,
            WITH_RELOAD_HANDLER,
        );

        let report = plan_and_signal(&shell, &FakeListeners::default(), &targets).await;

        assert_eq!(
            states(&report),
            vec![(
                "node-1".to_string(),
                NodeState::AwaitingAdoption(AdoptionWait::CertificateUnread)
            )]
        );
        assert!(shell.reads().is_empty());
        assert!(shell.signals().is_empty());
        assert!(report.pending());
    }

    #[tokio::test]
    async fn a_pod_whose_files_cannot_be_read_is_never_signalled() {
        let pod = running_pod(0, "uid-0");
        let targets = [target("node-1", Some(pod.clone()))];
        // The shell knows no pod, so every command fails.
        let shell = FakeShell::default();
        let listeners = FakeListeners::default().presenting(&pod, PREVIOUS_DER);

        let report = plan_and_signal(&shell, &listeners, &targets).await;

        assert_eq!(
            states(&report),
            vec![(
                "node-1".to_string(),
                NodeState::AwaitingProjection(ProjectionWait::Unread)
            )]
        );
        assert!(shell.signals().is_empty());
    }

    #[test]
    fn every_finding_decides_its_state_signal_and_record() {
        let now = at(2_000);
        let intended = certificate_sha256(RENEWED_DER);
        let current_record = record("node-1", "uid-0", 1_990, 1);
        let refused_record = record("node-1", "uid-0", 1_990, 2);
        let pod = |check| Finding::Pod {
            uid: "uid-0".to_string(),
            check,
        };
        let waiting = |state, record: Option<&CredentialReload>| Decision {
            state,
            signal: false,
            record: record.cloned(),
        };
        let cases = [
            (
                Finding::NoPod,
                Some(&current_record),
                waiting(NodeState::NoPod, None),
            ),
            (
                pod(Check::PresentsIntended),
                Some(&refused_record),
                waiting(NodeState::Current, None),
            ),
            (
                pod(Check::NotRunning),
                None,
                waiting(
                    NodeState::AwaitingAdoption(AdoptionWait::PodNotRunning),
                    None,
                ),
            ),
            (
                pod(Check::PresentedUnread),
                Some(&current_record),
                waiting(
                    NodeState::AwaitingAdoption(AdoptionWait::CertificateUnread),
                    Some(&current_record),
                ),
            ),
            (
                pod(Check::ProjectionBehind),
                None,
                waiting(NodeState::AwaitingProjection(ProjectionWait::Behind), None),
            ),
            (
                pod(Check::ProjectionUnread),
                None,
                waiting(NodeState::AwaitingProjection(ProjectionWait::Unread), None),
            ),
            (
                pod(Check::NoReloadHandler),
                None,
                waiting(
                    NodeState::AwaitingAdoption(AdoptionWait::ReadsOnItsOwn),
                    None,
                ),
            ),
            (
                pod(Check::HandlerUnread),
                None,
                waiting(
                    NodeState::AwaitingAdoption(AdoptionWait::HandlerUnread),
                    None,
                ),
            ),
            (
                pod(Check::HandlerUnread),
                Some(&refused_record),
                waiting(NodeState::NotAdopted, Some(&refused_record)),
            ),
            (
                pod(Check::Reloadable),
                None,
                Decision {
                    state: NodeState::AwaitingAdoption(AdoptionWait::Signalled),
                    signal: true,
                    record: Some(record("node-1", "uid-0", 2_000, 1)),
                },
            ),
            (
                pod(Check::Reloadable),
                Some(&current_record),
                waiting(
                    NodeState::AwaitingAdoption(AdoptionWait::Signalled),
                    Some(&current_record),
                ),
            ),
            (
                pod(Check::Reloadable),
                Some(&refused_record),
                waiting(NodeState::NotAdopted, Some(&refused_record)),
            ),
            (
                pod(Check::Reloadable),
                Some(&record("node-1", "uid-0", 1_940, 1)),
                Decision {
                    state: NodeState::NotAdopted,
                    signal: true,
                    record: Some(record("node-1", "uid-0", 2_000, 2)),
                },
            ),
        ];

        for (finding, previous, expected) in cases {
            assert_eq!(
                decide("node-1", &finding, &intended, previous, now),
                expected,
                "{finding:?} with {previous:?}"
            );
        }
    }

    #[test]
    fn a_record_for_another_pod_or_certificate_neither_holds_back_nor_reports_a_signal() {
        let now = at(2_000);
        let intended = certificate_sha256(RENEWED_DER);
        let finding = Finding::Pod {
            uid: "uid-0".to_string(),
            check: Check::Reloadable,
        };
        let other_pod = record("node-1", "uid-other", 1_999, 2);
        let mut other_certificate = record("node-1", "uid-0", 1_999, 2);
        other_certificate.certificate_sha256 = certificate_sha256(PREVIOUS_DER);

        for previous in [other_pod, other_certificate] {
            assert_eq!(
                decide("node-1", &finding, &intended, Some(&previous), now),
                Decision {
                    state: NodeState::AwaitingAdoption(AdoptionWait::Signalled),
                    signal: true,
                    record: Some(record("node-1", "uid-0", 2_000, 1)),
                }
            );
        }
        let waiting = Finding::Pod {
            uid: "uid-0".to_string(),
            check: Check::ProjectionBehind,
        };
        let stale = record("node-1", "uid-other", 1_999, 2);
        assert_eq!(
            decide("node-1", &waiting, &intended, Some(&stale), now).record,
            None
        );
    }

    #[test]
    fn the_signal_mask_says_whether_the_process_catches_sighup() {
        let status = |mask: &str| {
            format!(
                "Name:\tnervix-server\nSigIgn:\t0000000000001000\nSigCgt:\t{mask}\nCapInh:\t0\n"
            )
        };

        assert_eq!(catches_sighup(&status(WITH_RELOAD_HANDLER)), Some(true));
        assert_eq!(catches_sighup(&status(WITHOUT_RELOAD_HANDLER)), Some(false));
        assert_eq!(catches_sighup(&status("0000000000000001")), Some(true));
        assert_eq!(catches_sighup(&status("fffffffffffffffe")), Some(false));
        // A wider mask, as architectures with more signals print it.
        assert_eq!(
            catches_sighup(&status("00000000000000000000000000004003")),
            Some(true)
        );
        assert_eq!(catches_sighup("Name:\tnervix-server\nSigIgn:\t0\n"), None);
        assert_eq!(catches_sighup(&status("")), None);
        assert_eq!(catches_sighup(&status("not-hex")), None);
        assert_eq!(catches_sighup(&status("00004003 0001")), None);
    }

    #[test]
    fn the_fingerprint_is_the_lowercase_hex_sha256_of_the_der() {
        assert_eq!(
            certificate_sha256(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn the_condition_keeps_its_transition_time_until_its_status_changes() {
        let report = |state| CredentialsReport::of_node("node-1", state, Vec::new());
        let earlier = Time(at(1_000));
        let later = Time(at(2_000));

        let awaiting = report(NodeState::AwaitingProjection(ProjectionWait::Behind)).condition(
            &[],
            Some(1),
            earlier.clone(),
        );
        let still_awaiting = report(NodeState::NotAdopted).condition(
            std::slice::from_ref(&awaiting),
            Some(2),
            later.clone(),
        );
        let current = report(NodeState::Current).condition(
            std::slice::from_ref(&still_awaiting),
            Some(2),
            later.clone(),
        );

        assert_eq!(awaiting.reason, "AwaitingProjection");
        assert_eq!(still_awaiting.reason, "NotAdopted");
        assert_eq!(still_awaiting.last_transition_time, earlier);
        assert_eq!(still_awaiting.observed_generation, Some(2));
        assert_eq!(current.status, "True");
        assert_eq!(current.last_transition_time, later);
    }

    #[test]
    fn the_condition_names_the_most_pressing_state_and_every_waiting_node() {
        let report = CredentialsReport {
            nodes: Some(vec![
                NodeReport {
                    node: "node-1".to_string(),
                    state: NodeState::AwaitingProjection(ProjectionWait::Unread),
                },
                NodeReport {
                    node: "node-2".to_string(),
                    state: NodeState::NotAdopted,
                },
                NodeReport {
                    node: "node-3".to_string(),
                    state: NodeState::AwaitingAdoption(AdoptionWait::PodNotRunning),
                },
                NodeReport {
                    node: "node-4".to_string(),
                    state: NodeState::Current,
                },
            ]),
            records: Vec::new(),
        };

        let condition = condition_of(&report);

        assert_eq!(condition.reason, "NotAdopted");
        assert_eq!(
            condition.message,
            "Not adopted a minute after SIGHUP, signalled again at most once a minute: node-2. \
             Awaiting adoption: node-3 (pod not running). Awaiting the renewed files in the pods \
             of: node-1 (files unreadable)."
        );
    }

    #[test]
    fn a_report_that_could_not_list_the_pods_is_unknown_and_keeps_the_records() {
        let records = vec![record("node-1", "uid-0", 1_000, 1)];

        let report = CredentialsReport::unverified(records.clone());

        assert_eq!(report.records(), records.as_slice());
        assert!(!report.pending());
        let condition = condition_of(&report);
        assert_eq!(condition.status, "Unknown");
        assert_eq!(condition.reason, "Unverified");
    }

    #[test]
    fn every_node_is_matched_with_its_pod_and_the_credentials_written_for_it() {
        let now = OffsetDateTime::now_utc();
        let cluster = NervixCluster::new(
            "nervix",
            serde_json::from_value::<NervixClusterSpec>(
                serde_json::json!({ "image": "ghcr.io/nervix-io/nervix:test", "replicas": 4 }),
            )
            .expect("the spec deserializes"),
        );
        let authority = ClusterAuthority::generate(now).expect("a CA is generated");
        let secret = authority
            .credentials_secret(&cluster, "nervix", None, now)
            .expect("credentials are issued");
        let pod = |name: &str, phase: &str, ip: Option<&str>, deleting: bool| Pod {
            metadata: ObjectMeta {
                name: Some(name.to_string()),
                uid: Some(format!("uid-{name}")),
                deletion_timestamp: deleting.then(|| Time(at(1_000))),
                ..Default::default()
            },
            status: Some(PodStatus {
                phase: Some(phase.to_string()),
                pod_ip: ip.map(str::to_string),
                ..Default::default()
            }),
            ..Default::default()
        };
        let pods = [
            pod("nervix-0", "Running", Some("10.0.0.10"), false),
            pod("nervix-1", "Pending", None, false),
            pod("nervix-2", "Running", Some("fd00::2"), true),
            pod("nervix-9", "Running", Some("10.0.0.19"), false),
        ];

        let targets = targets(&cluster, &secret, &pods).expect("every node has credentials");

        let pods = targets
            .iter()
            .map(|target| (target.node.as_str(), target.pod.clone()))
            .collect::<Vec<_>>();
        assert_eq!(
            pods,
            vec![
                (
                    "node-1",
                    Some(NodePod {
                        name: "nervix-0".to_string(),
                        uid: "uid-nervix-0".to_string(),
                        listener: Some("10.0.0.10:47395".parse().expect("an address")),
                    })
                ),
                (
                    "node-2",
                    Some(NodePod {
                        name: "nervix-1".to_string(),
                        uid: "uid-nervix-1".to_string(),
                        listener: None,
                    })
                ),
                (
                    "node-3",
                    Some(NodePod {
                        name: "nervix-2".to_string(),
                        uid: "uid-nervix-2".to_string(),
                        listener: None,
                    })
                ),
                ("node-4", None),
            ]
        );
        let node_two = &targets[1];
        let expected = NodePublicCredentials::from_secret(&secret, 1).expect("node-2 credentials");
        assert_eq!(node_two.intended, expected);
        assert_eq!(
            node_two.fingerprint,
            certificate_sha256(&expected.certificate_der)
        );
    }

    /// A listener configured as the interconnect's is: TLS 1.3 only, a client certificate signed by
    /// the cluster CA required, ALPN `h2`, and the node's certificate and key from the credentials
    /// Secret.
    fn interconnect_listener_config(secret: &Secret) -> ServerConfig {
        let data = secret.data.as_ref().expect("the Secret has data");
        let authority = CertificateDer::from_pem_slice(&data["ca.pem"].0).expect("the CA parses");
        let chain = vec![
            CertificateDer::from_pem_slice(&data["node-1.crt"].0).expect("the certificate parses"),
        ];
        let key = PrivateKeyDer::from_pem_slice(&data["node-1.key"].0).expect("the key parses");
        let mut provider = default_provider();
        provider.cipher_suites = vec![
            cipher_suite::TLS13_AES_256_GCM_SHA384,
            cipher_suite::TLS13_AES_128_GCM_SHA256,
        ];
        provider.kx_groups = vec![kx_group::SECP256R1, kx_group::SECP384R1];
        let provider = Arc::new(provider);
        let mut roots = RootCertStore::empty();
        roots.add(authority).expect("the CA is a trust anchor");
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()
                .expect("the client verifier builds");
        let mut config = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("the provider offers TLS 1.3")
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, key)
            .expect("the key belongs to the certificate");
        config.alpn_protocols = vec![INTERCONNECT_ALPN.to_vec()];
        config
    }

    #[tokio::test]
    async fn the_probe_reads_the_certificate_of_a_listener_that_requires_client_certificates() {
        let now = OffsetDateTime::now_utc();
        let cluster = NervixCluster::new(
            "nervix",
            serde_json::from_value::<NervixClusterSpec>(
                serde_json::json!({ "image": "ghcr.io/nervix-io/nervix:test", "replicas": 1 }),
            )
            .expect("the spec deserializes"),
        );
        let authority = ClusterAuthority::generate(now).expect("a CA is generated");
        let secret = authority
            .credentials_secret(&cluster, "nervix", None, now)
            .expect("credentials are issued");
        let acceptor = TlsAcceptor::from(Arc::new(interconnect_listener_config(&secret)));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a local listener binds");
        let address = listener.local_addr().expect("the listener has an address");
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("the probe connects");
            acceptor.accept(stream).await.map(|_| ())
        });

        let presented = TlsListenerProbe::new()
            .presented_certificate(address)
            .await
            .expect("the probe reads the presented certificate");

        let intended = NodePublicCredentials::from_secret(&secret, 0).expect("node-1 credentials");
        assert_eq!(presented, intended.certificate_der);
        let accepted = server.await.expect("the listener task ends");
        assert!(
            accepted.is_err(),
            "the probe ends the handshake, so the listener authenticates no client"
        );
    }

    #[tokio::test]
    async fn the_probe_reports_a_listener_that_presents_no_certificate() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a local listener binds");
        let address = listener.local_addr().expect("the listener has an address");
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("the probe connects");
            stream
                .write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n")
                .await
                .expect("the answer is written");
        });

        let refused = TlsListenerProbe::new()
            .presented_certificate(address)
            .await
            .expect_err("a listener that does not speak TLS presents no certificate");

        assert!(matches!(refused, ProbeError::Handshake { .. }), "{refused}");
        server.await.expect("the listener task ends");

        let closed = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a local listener binds");
        let closed_address = closed.local_addr().expect("the listener has an address");
        drop(closed);
        let refused = TlsListenerProbe::new()
            .presented_certificate(closed_address)
            .await
            .expect_err("nothing listens");
        assert!(matches!(refused, ProbeError::Connect { .. }), "{refused}");
    }

    #[test]
    fn a_pod_runs_its_node_only_while_it_is_running_with_an_ip_and_not_being_deleted() {
        let pod = |phase: Option<&str>, ip: Option<&str>| Pod {
            metadata: ObjectMeta {
                name: Some("nervix-0".to_string()),
                uid: Some("uid-0".to_string()),
                ..Default::default()
            },
            status: Some(PodStatus {
                phase: phase.map(str::to_string),
                pod_ip: ip.map(str::to_string),
                ..Default::default()
            }),
            ..Default::default()
        };

        assert_eq!(
            listener_address(&pod(Some("Running"), Some("10.0.0.1"))),
            Some("10.0.0.1:47395".parse().expect("an address"))
        );
        assert_eq!(listener_address(&pod(Some("Running"), None)), None);
        assert_eq!(
            listener_address(&pod(Some("Running"), Some("not an ip"))),
            None
        );
        assert_eq!(
            listener_address(&pod(Some("Pending"), Some("10.0.0.1"))),
            None
        );
        assert_eq!(listener_address(&pod(None, Some("10.0.0.1"))), None);
        let mut deleting = pod(Some("Running"), Some("10.0.0.1"));
        deleting.metadata.deletion_timestamp = Some(Time(at(1_000)));
        assert_eq!(listener_address(&deleting), None);
        let mut unnamed = pod(Some("Running"), Some("10.0.0.1"));
        unnamed.metadata.uid = None;
        assert_eq!(NodePod::from_pod(&unnamed), None);
    }
}
