use std::collections::BTreeMap;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, CustomResource, Deserialize, JsonSchema, PartialEq, Serialize)]
#[kube(
    group = "nervix.io",
    version = "v1alpha1",
    kind = "NervixCluster",
    plural = "nervixclusters",
    namespaced,
    status = "NervixClusterStatus",
    shortname = "nvx",
    derive = "PartialEq",
    printcolumn = r#"{"name":"Replicas","type":"integer","jsonPath":".spec.replicas"}"#,
    printcolumn = r#"{"name":"Ready","type":"integer","jsonPath":".status.readyReplicas"}"#,
    printcolumn = r#"{"name":"Image","type":"string","jsonPath":".spec.image"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct NervixClusterSpec {
    pub image: String,
    #[serde(default = "default_replicas")]
    pub replicas: i32,
    #[serde(default)]
    pub cluster_id: Option<String>,
    /// Tags to give every Nervix node.
    #[serde(default)]
    pub node_tags: BTreeMap<String, String>,
    /// Tags to add or replace for named Nervix nodes, starting with node-1.
    #[serde(default)]
    #[schemars(extend("x-kubernetes-list-type" = "map", "x-kubernetes-list-map-keys" = ["name"]))]
    pub nodes: Vec<NodeSpec>,
    /// Secret key holding the initial user's password, used only while the operator initializes a
    /// new cluster.
    #[serde(default)]
    pub initial_user_password_secret_ref: Option<SecretKeyRef>,
    /// Cluster parameters the operator commits once, with `ALTER CLUSTER SET`, while it
    /// initializes a new cluster, which needs `initialUserPasswordSecretRef`.
    /// Nodes never receive cluster parameters as startup options: every start uses the cluster's
    /// committed parameters, and only `ALTER CLUSTER SET` changes them afterwards.
    #[serde(default)]
    pub initial_cluster_parameters: ClusterParameters,
    /// Size of each node's data volume.
    /// A node refuses to start on a volume smaller than any of its storage quotas.
    #[serde(default = "default_storage")]
    pub storage: String,
    #[serde(default)]
    pub log_filter: Option<String>,
    /// Seconds a node may spend shutting down after a fatal service failure.
    /// Omit this setting to use the server default. Zero forces exit immediately.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 0))]
    pub fatal_shutdown_timeout_seconds: Option<i32>,
    #[serde(default)]
    pub local_access: Option<LocalAccessSpec>,
    #[serde(default)]
    pub resources: ResourceSpec,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
pub struct NodeSpec {
    /// The Nervix node name, such as node-1 for the first pod.
    pub name: String,
    /// Tags that add to or replace the cluster-wide tags for this node.
    pub tags: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SecretKeyRef {
    /// Name of a Secret in the NervixCluster namespace.
    pub name: String,
    /// Key containing the initial password.
    pub key: String,
}

/// Nervix cluster parameters, each named as `ALTER CLUSTER SET` names it.
#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterParameters {
    /// `RUNTIME_STATE_REPLICA_COUNT`: how many nodes besides its owner hold a replica of each piece of
    /// runtime state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 0))]
    pub runtime_state_replica_count: Option<i32>,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalAccessSpec {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_bootstrap_grpc_node_port")]
    pub bootstrap_grpc_node_port: i32,
    #[serde(default = "default_bootstrap_web_console_node_port")]
    pub bootstrap_web_console_node_port: i32,
    #[serde(default = "default_bootstrap_observability_node_port")]
    pub bootstrap_observability_node_port: i32,
    #[serde(default = "default_first_node_grpc_node_port")]
    pub first_node_grpc_node_port: i32,
    #[serde(default = "default_first_node_web_console_node_port")]
    pub first_node_web_console_node_port: i32,
    #[serde(default = "default_first_node_observability_node_port")]
    pub first_node_observability_node_port: i32,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResourceSpec {
    #[serde(default = "default_cpu_request")]
    pub cpu_request: String,
    #[serde(default = "default_memory_request")]
    pub memory_request: String,
    /// Memory limit of each node's container.
    /// A node refuses to start when its memory limit cannot hold its memory budgets.
    #[serde(default = "default_memory_limit")]
    pub memory_limit: String,
}

impl Default for ResourceSpec {
    fn default() -> Self {
        Self {
            cpu_request: default_cpu_request(),
            memory_request: default_memory_request(),
            memory_limit: default_memory_limit(),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NervixClusterStatus {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    pub initialization_phase: Option<NervixClusterInitializationPhase>,
    /// The cluster parameters the operator committed while it initialized the cluster, empty when
    /// it was asked for none. Absent when the operator did not initialize the cluster.
    pub initial_cluster_parameters: Option<ClusterParameters>,
    #[serde(default)]
    pub ready_replicas: i32,
    #[serde(default)]
    pub replicas: i32,
    #[serde(default)]
    pub nodes: Vec<NervixNodeStatus>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    /// The running nodes the operator signalled to load renewed interconnect credentials that they
    /// did not present yet, at most one record per node. A record lasts until the node presents the
    /// certificate it names, its pod is replaced or a newer certificate replaces it.
    #[serde(default)]
    pub credential_reloads: Vec<CredentialReload>,
}

#[derive(Clone, Copy, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum NervixClusterInitializationPhase {
    Initializing,
    RemovingCredentials,
    Initialized,
}

/// A SIGHUP the operator sent the Nervix process of one pod, so that the node loads the
/// interconnect credentials the operator wrote for it.
#[derive(Clone, Debug, Deserialize, Eq, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialReload {
    /// The Nervix node, such as node-1.
    pub node: String,
    /// The UID of the pod the operator signalled.
    pub pod_uid: String,
    /// The SHA-256 fingerprint of the certificate the node should present: the lowercase hex
    /// SHA-256 digest of its DER encoding.
    pub certificate_sha256: String,
    /// When the operator last signalled the pod for this certificate.
    pub signaled_at: Time,
    /// How many times the operator signalled the pod for this certificate. More than one means
    /// that the node did not present it after an earlier signal.
    #[schemars(range(min = 1))]
    pub signals: i32,
}

#[derive(Clone, Debug, Deserialize, JsonSchema, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NervixNodeStatus {
    pub name: String,
    pub ordinal: i32,
    pub grpc_advertise_address: String,
    pub web_console_advertise_address: String,
    pub interconnect_advertise_address: String,
}

impl NervixClusterSpec {
    pub fn normalized_replicas(&self) -> i32 {
        self.replicas.max(1)
    }

    pub fn resolved_cluster_id(&self, name: &str) -> String {
        self.cluster_id.clone().unwrap_or_else(|| name.to_string())
    }
}

pub fn default_replicas() -> i32 {
    3
}

fn default_true() -> bool {
    true
}

fn default_storage() -> String {
    "20Gi".to_string()
}

fn default_cpu_request() -> String {
    "250m".to_string()
}

fn default_memory_request() -> String {
    "512Mi".to_string()
}

fn default_memory_limit() -> String {
    "3Gi".to_string()
}

fn default_bootstrap_grpc_node_port() -> i32 {
    31390
}

fn default_bootstrap_web_console_node_port() -> i32 {
    31420
}

fn default_bootstrap_observability_node_port() -> i32 {
    31090
}

fn default_first_node_grpc_node_port() -> i32 {
    31391
}

fn default_first_node_web_console_node_port() -> i32 {
    31421
}

fn default_first_node_observability_node_port() -> i32 {
    31091
}

#[cfg(test)]
mod tests {
    use kube::CustomResourceExt;

    use super::*;

    #[test]
    fn checked_in_crds_match_the_generated_crd() {
        let generated = serde_json::to_value(NervixCluster::crd()).expect("the CRD serializes");
        for (path, checked_in) in [
            ("deploy/crd.yaml", include_str!("../deploy/crd.yaml")),
            (
                "charts/nervix-k8s-operator/crds/nervixclusters.nervix.io.yaml",
                include_str!("../charts/nervix-k8s-operator/crds/nervixclusters.nervix.io.yaml"),
            ),
        ] {
            let checked_in: serde_json::Value =
                serde_yaml::from_str(checked_in).expect("the checked-in CRD parses");
            assert_eq!(
                checked_in, generated,
                "{path} differs from `cargo run -- crd`"
            );
        }
    }

    #[test]
    fn the_example_spells_out_the_default_storage_and_resources() {
        let defaults: NervixClusterSpec =
            serde_json::from_value(serde_json::json!({ "image": "ghcr.io/nervix-io/nervix:test" }))
                .expect("a spec with only an image deserializes");
        let example =
            serde_yaml::Deserializer::from_str(include_str!("../examples/nervix-cluster.yaml"))
                .map(|document| {
                    serde_yaml::Value::deserialize(document).expect("the document parses")
                })
                .find(|document| document["kind"] == "NervixCluster")
                .expect("the example creates a NervixCluster");
        let spec: NervixClusterSpec =
            serde_yaml::from_value(example["spec"].clone()).expect("the example spec parses");

        assert_eq!(spec.storage, defaults.storage);
        assert_eq!(spec.resources, defaults.resources);
    }

    #[test]
    fn absent_initialization_phase_serializes_as_null_for_merge_patch_clearing() {
        let status =
            serde_json::to_value(NervixClusterStatus::default()).expect("status serializes");

        assert_eq!(
            status.get("initializationPhase"),
            Some(&serde_json::Value::Null)
        );
    }
}
