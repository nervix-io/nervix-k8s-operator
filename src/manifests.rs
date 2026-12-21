use std::collections::BTreeMap;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Condition;
use k8s_openapi::{
    api::{
        apps::v1::{StatefulSet, StatefulSetSpec},
        core::v1::{
            Container, ContainerPort, EnvVar, EnvVarSource, ExecAction, HTTPGetAction,
            ObjectFieldSelector, PersistentVolumeClaim, PersistentVolumeClaimSpec,
            PodSecurityContext, PodSpec, PodTemplateSpec, Probe, ResourceRequirements,
            SecretKeySelector, SecretVolumeSource, SecurityContext, Service, ServicePort,
            ServiceSpec, Volume, VolumeMount,
        },
    },
    apimachinery::pkg::{
        api::resource::Quantity, apis::meta::v1::ObjectMeta, util::intstr::IntOrString,
    },
};
use kube::{Resource, ResourceExt};

use crate::{
    api::{
        ClusterParameters, CredentialReload, LocalAccessSpec, NervixCluster,
        NervixClusterInitializationPhase, NervixClusterStatus, NervixNodeStatus, SecretKeyRef,
    },
    interconnect_tls,
    node_tags::NodeTagArguments,
};

const APP_NAME: &str = "nervix";
/// The container that runs Nervix in every node pod.
pub(crate) const CONTAINER_NAME: &str = APP_NAME;
const NERVIX_CLI: &str = "/usr/local/bin/nervix-cli";
/// The session endpoint of the node in the same pod.
const LOCAL_SESSION_ENDPOINT: &str = "http://127.0.0.1:47391";
/// Holds the initial user's password, only in the bootstrap pod and only while the cluster
/// initializes.
const INITIAL_PASSWORD_ENV: &str = "NERVIX_INITIAL_USER_PASSWORD";
const COMMON_NODE_TAGS_ENV: &str = "NERVIX_OPERATOR_COMMON_NODE_TAGS";
const FATAL_SHUTDOWN_TIMEOUT_ENV: &str = "NERVIX_SHUTDOWN_FATAL_TIMEOUT";
const GRPC_PORT: i32 = 47391;
/// The port every node's interconnect listener binds, which the operator also connects to when it
/// reads the certificate a node presents.
pub(crate) const INTERCONNECT_PORT: u16 = 47395;
const HTTP_PORT: i32 = 8080;
const HTTPS_PORT: i32 = 8443;
const OBSERVABILITY_PORT: i32 = 9090;
const WEB_CONSOLE_PORT: i32 = 47420;
/// The shutdown timeout every node is started with, as `--shutdown-timeout`. SIGTERM starts a
/// node's graceful shutdown, and this bounds how long its work may take to move to the other
/// nodes. It is large on purpose: a normal shutdown ends well before it, and a node that reaches it
/// reports a cluster disruption.
const SHUTDOWN_TIMEOUT_SECONDS: i64 = 600;
/// How much longer the kubelet waits than the shutdown timeout before it kills a pod: the time a
/// node's shutdown takes beyond that timeout to save its state and tear down.
const SHUTDOWN_TIMEOUT_ALLOWANCE_SECONDS: i64 = 120;
/// The kubelet waits for the shutdown timeout and its allowance, so its SIGKILL does not cut a
/// working shutdown short. Nervix puts no limit of its own on the save, so a save that never ends
/// is still ended by that SIGKILL.
const TERMINATION_GRACE_PERIOD_SECONDS: i64 =
    SHUTDOWN_TIMEOUT_SECONDS + SHUTDOWN_TIMEOUT_ALLOWANCE_SECONDS;
/// A container that exits on an error without writing a termination message reports the tail of its
/// log instead, so a node's startup refusal appears in its pod's status.
const TERMINATION_MESSAGE_POLICY: &str = "FallbackToLogsOnError";
const INTERCONNECT_TLS_VOLUME: &str = "interconnect-tls";
/// Read access for the pod's group, which `fs_group` makes the Nervix user's.
const INTERCONNECT_TLS_MODE: i32 = 0o440;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum StatefulSetMode {
    Initializing,
    RemovingCredentials,
    Running,
}

pub fn headless_service(cluster: &NervixCluster) -> Service {
    Service {
        metadata: child_metadata(
            cluster,
            &headless_service_name(cluster),
            component_labels(cluster, "application"),
        ),
        spec: Some(ServiceSpec {
            cluster_ip: Some("None".to_string()),
            publish_not_ready_addresses: Some(true),
            selector: Some(selector_labels(cluster)),
            ports: Some(vec![
                service_port("grpc", GRPC_PORT),
                service_port("interconnect", i32::from(INTERCONNECT_PORT)),
                service_port("http", HTTP_PORT),
                service_port("https", HTTPS_PORT),
                service_port("web-console", WEB_CONSOLE_PORT),
                service_port("observability", OBSERVABILITY_PORT),
            ]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub fn cluster_service(cluster: &NervixCluster) -> Service {
    Service {
        metadata: child_metadata(
            cluster,
            &cluster.name_any(),
            component_labels(cluster, "application"),
        ),
        spec: Some(ServiceSpec {
            type_: Some("ClusterIP".to_string()),
            selector: Some(selector_labels(cluster)),
            ports: Some(vec![
                service_port("grpc", GRPC_PORT),
                service_port("interconnect", i32::from(INTERCONNECT_PORT)),
                service_port("http", HTTP_PORT),
                service_port("https", HTTPS_PORT),
                service_port("web-console", WEB_CONSOLE_PORT),
                service_port("observability", OBSERVABILITY_PORT),
            ]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub fn bootstrap_local_service(cluster: &NervixCluster, access: &LocalAccessSpec) -> Service {
    let name = local_service_name(cluster);
    Service {
        metadata: child_metadata(cluster, &name, component_labels(cluster, "local-access")),
        spec: Some(ServiceSpec {
            type_: Some("NodePort".to_string()),
            selector: Some(selector_labels(cluster)),
            ports: Some(vec![
                node_port("grpc", GRPC_PORT, access.bootstrap_grpc_node_port),
                node_port(
                    "web-console",
                    WEB_CONSOLE_PORT,
                    access.bootstrap_web_console_node_port,
                ),
                node_port(
                    "observability",
                    OBSERVABILITY_PORT,
                    access.bootstrap_observability_node_port,
                ),
            ]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub fn node_local_service(
    cluster: &NervixCluster,
    access: &LocalAccessSpec,
    ordinal: i32,
) -> Service {
    let pod_name = pod_name(cluster, ordinal);
    let mut selector = BTreeMap::new();
    selector.insert(
        "statefulset.kubernetes.io/pod-name".to_string(),
        pod_name.clone(),
    );

    Service {
        metadata: child_metadata(
            cluster,
            &node_local_service_name(cluster, ordinal),
            component_labels(cluster, "local-access"),
        ),
        spec: Some(ServiceSpec {
            type_: Some("NodePort".to_string()),
            selector: Some(selector),
            ports: Some(vec![
                node_port(
                    "grpc",
                    GRPC_PORT,
                    access.first_node_grpc_node_port + ordinal,
                ),
                node_port(
                    "web-console",
                    WEB_CONSOLE_PORT,
                    access.first_node_web_console_node_port + ordinal,
                ),
                node_port(
                    "observability",
                    OBSERVABILITY_PORT,
                    access.first_node_observability_node_port + ordinal,
                ),
            ]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub(crate) fn stateful_set(
    cluster: &NervixCluster,
    mode: StatefulSetMode,
    tags: &NodeTagArguments,
) -> StatefulSet {
    let name = cluster.name_any();
    let spec = &cluster.spec;
    let labels = component_labels(cluster, "application");
    let selector = selector_labels(cluster);
    let replicas = match mode {
        StatefulSetMode::Initializing | StatefulSetMode::RemovingCredentials => 1,
        StatefulSetMode::Running => spec.normalized_replicas(),
    };

    StatefulSet {
        metadata: child_metadata(cluster, &name, labels.clone()),
        spec: Some(StatefulSetSpec {
            service_name: Some(headless_service_name(cluster)),
            replicas: Some(replicas),
            pod_management_policy: Some("OrderedReady".to_string()),
            selector: k8s_openapi::apimachinery::pkg::apis::meta::v1::LabelSelector {
                match_labels: Some(selector),
                ..Default::default()
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(labels),
                    ..Default::default()
                }),
                spec: Some(PodSpec {
                    security_context: Some(PodSecurityContext {
                        fs_group: Some(10001),
                        fs_group_change_policy: Some("OnRootMismatch".to_string()),
                        ..Default::default()
                    }),
                    termination_grace_period_seconds: Some(TERMINATION_GRACE_PERIOD_SECONDS),
                    containers: vec![container(cluster, mode, tags)],
                    volumes: Some(vec![Volume {
                        name: INTERCONNECT_TLS_VOLUME.to_string(),
                        secret: Some(SecretVolumeSource {
                            secret_name: Some(interconnect_tls::credentials_secret_name(cluster)),
                            default_mode: Some(INTERCONNECT_TLS_MODE),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }]),
                    ..Default::default()
                }),
            },
            volume_claim_templates: Some(vec![PersistentVolumeClaim {
                metadata: ObjectMeta {
                    name: Some("data".to_string()),
                    labels: Some(component_labels(cluster, "application")),
                    ..Default::default()
                },
                spec: Some(PersistentVolumeClaimSpec {
                    access_modes: Some(vec!["ReadWriteOnce".to_string()]),
                    resources: Some(k8s_openapi::api::core::v1::VolumeResourceRequirements {
                        requests: Some(quantity_map([("storage", &spec.storage)])),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub fn status(
    cluster: &NervixCluster,
    ready_replicas: i32,
    initialization_phase: Option<NervixClusterInitializationPhase>,
    initial_cluster_parameters: Option<ClusterParameters>,
    conditions: Vec<Condition>,
    credential_reloads: Vec<CredentialReload>,
) -> NervixClusterStatus {
    let namespace = cluster.namespace().unwrap_or_else(|| "default".to_string());
    let replicas = cluster.spec.normalized_replicas();

    NervixClusterStatus {
        observed_generation: cluster.metadata.generation,
        initialization_phase,
        initial_cluster_parameters,
        ready_replicas,
        replicas,
        nodes: (0..replicas)
            .map(|ordinal| node_status(&namespace, cluster, ordinal))
            .collect(),
        conditions,
        credential_reloads,
    }
}

fn node_status(namespace: &str, cluster: &NervixCluster, ordinal: i32) -> NervixNodeStatus {
    let pod = pod_name(cluster, ordinal);
    let fqdn = pod_fqdn(namespace, cluster, ordinal);
    let grpc = if let Some(access) = enabled_local_access(cluster) {
        format!("$(HOST_IP):{}", access.first_node_grpc_node_port + ordinal)
    } else {
        format!("{fqdn}:{GRPC_PORT}")
    };
    let web_console = if let Some(access) = enabled_local_access(cluster) {
        format!(
            "$(HOST_IP):{}",
            access.first_node_web_console_node_port + ordinal
        )
    } else {
        format!("{fqdn}:{WEB_CONSOLE_PORT}")
    };

    NervixNodeStatus {
        name: pod,
        ordinal,
        grpc_advertise_address: grpc,
        web_console_advertise_address: web_console,
        interconnect_advertise_address: format!("{fqdn}:{INTERCONNECT_PORT}"),
    }
}

fn container(cluster: &NervixCluster, mode: StatefulSetMode, tags: &NodeTagArguments) -> Container {
    let spec = &cluster.spec;
    let mut env = vec![
        field_env("POD_NAMESPACE", "metadata.namespace"),
        field_env("HOST_IP", "status.hostIP"),
        EnvVar {
            name: "RUST_LOG".to_string(),
            value: Some(
                spec.log_filter
                    .clone()
                    .unwrap_or_else(|| "info,nervix=info".to_string()),
            ),
            ..Default::default()
        },
    ];
    if mode == StatefulSetMode::Initializing
        && let Some(secret_ref) = &spec.initial_user_password_secret_ref
    {
        env.push(secret_env(INITIAL_PASSWORD_ENV, secret_ref));
    }
    if let Some(seconds) = spec.fatal_shutdown_timeout_seconds {
        env.push(EnvVar {
            name: FATAL_SHUTDOWN_TIMEOUT_ENV.to_string(),
            value: Some(format!("{seconds}s")),
            ..Default::default()
        });
    }
    let tag_setup = node_tags_setup(tags, &mut env);

    Container {
        name: CONTAINER_NAME.to_string(),
        image: Some(spec.image.clone()),
        image_pull_policy: Some("IfNotPresent".to_string()),
        security_context: Some(SecurityContext {
            allow_privilege_escalation: Some(false),
            run_as_group: Some(10001),
            run_as_non_root: Some(true),
            run_as_user: Some(10001),
            ..Default::default()
        }),
        command: Some(vec![
            "/bin/sh".to_string(),
            "-ec".to_string(),
            startup_script(cluster, &tag_setup),
        ]),
        env: Some(env),
        ports: Some(vec![
            container_port("grpc", GRPC_PORT, "TCP"),
            container_port("interconnect", i32::from(INTERCONNECT_PORT), "TCP"),
            container_port("http", HTTP_PORT, "TCP"),
            container_port("https", HTTPS_PORT, "TCP"),
            container_port("web-console", WEB_CONSOLE_PORT, "TCP"),
            container_port("observability", OBSERVABILITY_PORT, "TCP"),
        ]),
        readiness_probe: Some(match mode {
            StatefulSetMode::Initializing => initial_password_probe(),
            StatefulSetMode::RemovingCredentials | StatefulSetMode::Running => {
                http_probe("/readyz", 5, 6)
            }
        }),
        liveness_probe: Some(http_probe("/livez", 10, 3)),
        startup_probe: Some(http_probe("/livez", 5, 24)),
        termination_message_policy: Some(TERMINATION_MESSAGE_POLICY.to_string()),
        resources: Some(ResourceRequirements {
            requests: Some(quantity_map([
                ("cpu", &spec.resources.cpu_request),
                ("memory", &spec.resources.memory_request),
            ])),
            limits: Some(quantity_map([("memory", &spec.resources.memory_limit)])),
            ..Default::default()
        }),
        volume_mounts: Some(vec![
            VolumeMount {
                name: "data".to_string(),
                mount_path: "/var/lib/nervix".to_string(),
                ..Default::default()
            },
            VolumeMount {
                name: INTERCONNECT_TLS_VOLUME.to_string(),
                mount_path: interconnect_tls::MOUNT_PATH.to_string(),
                read_only: Some(true),
                ..Default::default()
            },
        ]),
        ..Default::default()
    }
}

/// Select the complete tag argument after the script computes the pod's Nervix node number.
/// User tag text stays in environment values. Only the node number enters the shell script.
fn node_tags_setup(tags: &NodeTagArguments, env: &mut Vec<EnvVar>) -> String {
    if tags.common.is_empty() && tags.by_number.is_empty() {
        return String::new();
    }
    env.push(node_tags_env(
        COMMON_NODE_TAGS_ENV.to_string(),
        &tags.common,
    ));

    let mut script = String::from("case \"$node_number\" in\n");
    for (number, value) in &tags.by_number {
        let name = format!("NERVIX_OPERATOR_NODE_TAGS_{number}");
        let arm = format!("  {number}) node_tags=\"${name}\" ;;\n");
        script.push_str(&arm);
        env.push(node_tags_env(name, value));
    }
    let default = format!("  *) node_tags=\"${COMMON_NODE_TAGS_ENV}\" ;;\n");
    script.push_str(&default);
    script.push_str(
        r#"esac
set --
if [ -n "$node_tags" ]; then
  set -- --node-tags "$node_tags"
fi
"#,
    );
    script
}

fn node_tags_env(name: String, value: &str) -> EnvVar {
    EnvVar {
        name,
        // The kubelet reduces each escaped dollar to a literal one in the pod's environment.
        value: Some(value.replace('$', "$$")),
        ..Default::default()
    }
}

/// The command every node pod starts Nervix with. It passes no cluster parameter: options that seed
/// cluster parameters are legal only on the first start of a new cluster, so every start of every
/// pod, the bootstrap pod's included, uses the cluster's committed parameters. The operator commits
/// the requested initial parameters while it initializes the cluster; see `initial_parameters`.
fn startup_script(cluster: &NervixCluster, tag_setup: &str) -> String {
    let name = cluster.name_any();
    let cluster_id = cluster.spec.resolved_cluster_id(&name);
    let headless = headless_service_name(cluster);
    let grpc_advertise = if let Some(access) = enabled_local_access(cluster) {
        format!(
            "\"${{HOST_IP}}:$(({} + ordinal))\"",
            access.first_node_grpc_node_port
        )
    } else {
        "\"${pod_fqdn}:47391\"".to_string()
    };
    let web_console_advertise = if let Some(access) = enabled_local_access(cluster) {
        format!(
            "\"${{HOST_IP}}:$(({} + ordinal))\"",
            access.first_node_web_console_node_port
        )
    } else {
        "\"${pod_fqdn}:47420\"".to_string()
    };

    let tls_directory = interconnect_tls::MOUNT_PATH;
    let ca_file = interconnect_tls::CA_FILE;
    let certificate_suffix = interconnect_tls::CERTIFICATE_SUFFIX;
    let private_key_suffix = interconnect_tls::PRIVATE_KEY_SUFFIX;
    let tag_arguments = if tag_setup.is_empty() { "" } else { " \"$@\"" };

    format!(
        r#"ordinal="${{HOSTNAME##*-}}"
node_number=$((ordinal + 1))
node_id="node-${{node_number}}"
pod_fqdn="${{HOSTNAME}}.{headless}.${{POD_NAMESPACE}}.svc.cluster.local"
if [ "${{ordinal}}" = "0" ]; then
  bootstrap_args="--allow-bootstrap"
else
  bootstrap_args="--cluster-bootstrap-host {name}-0.{headless}.${{POD_NAMESPACE}}.svc.cluster.local:47395"
fi
{tag_setup}
exec /usr/local/bin/nervix-server \
  --client-session-grpc-server-http-listen-addr 0.0.0.0:47391 \
  --client-session-grpc-server-transport-mode http \
  --client-session-grpc-server-http-advertise-addr {grpc_advertise} \
  --endpoint-http-listen-addr 0.0.0.0:{HTTP_PORT} \
  --endpoint-https-listen-addr 0.0.0.0:{HTTPS_PORT} \
  --observability-listen-addr 0.0.0.0:9090 \
  --web-console-listen-addr 0.0.0.0:47420 \
  --web-console-advertise-addr {web_console_advertise} \
  --cluster-id {cluster_id} \
  --node-id "${{node_id}}" \
  --interconnect-listen-addr 0.0.0.0:47395 \
  --interconnect-advertise-addr "${{pod_fqdn}}:47395" \
  --interconnect-tls-ca {tls_directory}/{ca_file} \
  --interconnect-tls-cert "{tls_directory}/${{node_id}}{certificate_suffix}" \
  --interconnect-tls-key "{tls_directory}/${{node_id}}{private_key_suffix}" \
  --node-data-directory /var/lib/nervix/db \
  --shutdown-timeout {SHUTDOWN_TIMEOUT_SECONDS}s \
  ${{bootstrap_args}}{tag_arguments}
"#
    )
}

fn enabled_local_access(cluster: &NervixCluster) -> Option<&LocalAccessSpec> {
    cluster
        .spec
        .local_access
        .as_ref()
        .filter(|access| access.enabled)
}

pub(crate) fn child_metadata(
    cluster: &NervixCluster,
    name: &str,
    labels: BTreeMap<String, String>,
) -> ObjectMeta {
    ObjectMeta {
        name: Some(name.to_string()),
        namespace: cluster.namespace(),
        labels: Some(labels),
        owner_references: cluster.controller_owner_ref(&()).map(|owner| vec![owner]),
        ..Default::default()
    }
}

fn selector_labels(cluster: &NervixCluster) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::new();
    labels.insert("app.kubernetes.io/name".to_string(), APP_NAME.to_string());
    labels.insert("app.kubernetes.io/instance".to_string(), cluster.name_any());
    labels
}

/// The label selector that lists the pods of `cluster`'s StatefulSet.
pub(crate) fn pod_selector(cluster: &NervixCluster) -> String {
    let labels = selector_labels(cluster)
        .into_iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>();
    labels.join(",")
}

pub(crate) fn component_labels(
    cluster: &NervixCluster,
    component: &str,
) -> BTreeMap<String, String> {
    let mut labels = BTreeMap::new();
    labels.insert("app.kubernetes.io/name".to_string(), APP_NAME.to_string());
    labels.insert("app.kubernetes.io/instance".to_string(), cluster.name_any());
    labels.insert(
        "app.kubernetes.io/component".to_string(),
        component.to_string(),
    );
    labels.insert(
        "app.kubernetes.io/managed-by".to_string(),
        "nervix-k8s-operator".to_string(),
    );
    labels
}

fn service_port(name: &str, port: i32) -> ServicePort {
    ServicePort {
        name: Some(name.to_string()),
        port,
        target_port: Some(IntOrString::String(name.to_string())),
        protocol: Some("TCP".to_string()),
        ..Default::default()
    }
}

fn node_port(name: &str, port: i32, node_port: i32) -> ServicePort {
    ServicePort {
        node_port: Some(node_port),
        ..service_port(name, port)
    }
}

fn container_port(name: &str, port: i32, protocol: &str) -> ContainerPort {
    ContainerPort {
        name: Some(name.to_string()),
        container_port: port,
        protocol: Some(protocol.to_string()),
        ..Default::default()
    }
}

fn field_env(name: &str, field_path: &str) -> EnvVar {
    EnvVar {
        name: name.to_string(),
        value_from: Some(EnvVarSource {
            field_ref: Some(ObjectFieldSelector {
                api_version: Some("v1".to_string()),
                field_path: field_path.to_string(),
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn secret_env(name: &str, secret_ref: &SecretKeyRef) -> EnvVar {
    EnvVar {
        name: name.to_string(),
        value_from: Some(EnvVarSource {
            secret_key_ref: Some(SecretKeySelector {
                name: secret_ref.name.clone(),
                key: secret_ref.key.clone(),
                optional: Some(false),
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn initial_password_probe() -> Probe {
    Probe {
        exec: Some(ExecAction {
            command: Some(vec![
                "/bin/sh".to_string(),
                "-ec".to_string(),
                format!(
                    "NERVIX_PASSWORD=\"${{{INITIAL_PASSWORD_ENV}}}\" exec {NERVIX_CLI} \
                     --server {LOCAL_SESSION_ENDPOINT} --command 'SHOW CLUSTER STATUS;' >/dev/null"
                ),
            ]),
        }),
        period_seconds: Some(5),
        failure_threshold: Some(24),
        ..Default::default()
    }
}

/// Runs `statement` once with the pod's `nervix-cli` against the node in the same pod,
/// authenticated as the initial user with the initial password that the bootstrap pod holds while
/// the cluster initializes. The statement is the shell's first argument, never part of the script.
pub(crate) fn initial_credential_cli_command(statement: &str) -> Vec<String> {
    vec![
        "/bin/sh".to_string(),
        "-ec".to_string(),
        format!(
            "NERVIX_PASSWORD=\"${{{INITIAL_PASSWORD_ENV}}}\" exec {NERVIX_CLI} \
             --server {LOCAL_SESSION_ENDPOINT} --command \"$1\""
        ),
        "nervix-cli".to_string(),
        statement.to_string(),
    ]
}

fn http_probe(path: &str, period_seconds: i32, failure_threshold: i32) -> Probe {
    Probe {
        http_get: Some(HTTPGetAction {
            path: Some(path.to_string()),
            port: IntOrString::String("observability".to_string()),
            ..Default::default()
        }),
        period_seconds: Some(period_seconds),
        failure_threshold: Some(failure_threshold),
        ..Default::default()
    }
}

fn quantity_map<const N: usize>(items: [(&str, &String); N]) -> BTreeMap<String, Quantity> {
    items
        .into_iter()
        .map(|(key, value)| (key.to_string(), Quantity(value.clone())))
        .collect()
}

fn headless_service_name(cluster: &NervixCluster) -> String {
    format!("{}-headless", cluster.name_any())
}

fn local_service_name(cluster: &NervixCluster) -> String {
    format!("{}-local", cluster.name_any())
}

fn node_local_service_name(cluster: &NervixCluster, ordinal: i32) -> String {
    format!("{}-local-node-{}", cluster.name_any(), ordinal + 1)
}

/// The name of the pod with `ordinal`; ordinal 0 is the bootstrap node, `node-1`.
pub(crate) fn pod_name(cluster: &NervixCluster, ordinal: i32) -> String {
    format!("{}-{ordinal}", cluster.name_any())
}

/// The node ID the startup script gives the pod with `ordinal`.
pub(crate) fn node_id(ordinal: i32) -> String {
    format!("node-{}", ordinal + 1)
}

/// The host name the pod with `ordinal` advertises, through the headless service.
pub(crate) fn pod_fqdn(namespace: &str, cluster: &NervixCluster, ordinal: i32) -> String {
    format!(
        "{}.{}.{namespace}.svc.cluster.local",
        pod_name(cluster, ordinal),
        headless_service_name(cluster)
    )
}

#[cfg(test)]
mod tests {
    use kube::ResourceExt;

    use crate::api::{LocalAccessSpec, NervixClusterSpec};

    use super::*;

    fn stateful_set(cluster: &NervixCluster, mode: StatefulSetMode) -> StatefulSet {
        let tags = NodeTagArguments::from_spec(&cluster.spec).expect("the test tags are valid");
        super::stateful_set(cluster, mode, &tags)
    }

    #[test]
    fn the_pod_selector_selects_the_stateful_set_pods() {
        let cluster = cluster();
        let stateful_set = stateful_set(&cluster, StatefulSetMode::Running);
        let pod_labels = stateful_set
            .spec
            .unwrap()
            .template
            .metadata
            .unwrap()
            .labels
            .unwrap();

        let selector = pod_selector(&cluster);

        assert_eq!(
            selector,
            "app.kubernetes.io/instance=nervix,app.kubernetes.io/name=nervix"
        );
        for requirement in selector.split(',') {
            let (key, value) = requirement
                .split_once('=')
                .expect("each requirement is key=value");
            assert_eq!(pod_labels.get(key).map(String::as_str), Some(value));
        }
    }

    #[test]
    fn fatal_shutdown_timeout_reaches_each_node_in_every_stateful_set_mode() {
        let original = cluster();
        let mut resource = serde_json::to_value(&original).expect("the cluster is serializable");
        resource["spec"]["fatalShutdownTimeoutSeconds"] = serde_json::json!(45);
        let configured: NervixCluster =
            serde_json::from_value(resource).expect("the cluster setting is valid");

        for mode in [
            StatefulSetMode::Initializing,
            StatefulSetMode::RemovingCredentials,
            StatefulSetMode::Running,
        ] {
            let defaults = stateful_set(&original, mode).spec.unwrap();
            let configured = stateful_set(&configured, mode).spec.unwrap();
            let default_pod = defaults.template.spec.unwrap();
            let configured_pod = configured.template.spec.unwrap();
            let env = configured_pod.containers[0].env.as_ref().unwrap();
            let timeout = env
                .iter()
                .find(|entry| entry.name == "NERVIX_SHUTDOWN_FATAL_TIMEOUT")
                .expect("every node receives the configured fatal shutdown timeout");
            assert_eq!(timeout.value.as_deref(), Some("45s"));
            let default_env = default_pod.containers[0].env.as_ref().unwrap();
            assert!(default_env.iter().all(|entry| entry.name != timeout.name));
            assert_eq!(
                configured_pod.termination_grace_period_seconds,
                default_pod.termination_grace_period_seconds
            );
            assert_eq!(
                configured_pod.containers[0].command,
                default_pod.containers[0].command
            );
        }
    }

    #[test]
    fn stateful_set_pod_labels_satisfy_service_selector() {
        let cluster = cluster();
        let service = cluster_service(&cluster);
        let stateful_set = stateful_set(&cluster, StatefulSetMode::Running);

        let selector = service.spec.unwrap().selector.unwrap();
        let pod_labels = stateful_set
            .spec
            .unwrap()
            .template
            .metadata
            .unwrap()
            .labels
            .unwrap();

        for (key, value) in selector {
            assert_eq!(pod_labels.get(&key), Some(&value));
        }
    }

    #[test]
    fn local_access_creates_one_bootstrap_and_one_service_per_node() {
        let cluster = cluster();
        let access = cluster.spec.local_access.as_ref().unwrap();

        let bootstrap = bootstrap_local_service(&cluster, access);
        assert_eq!(bootstrap.name_any(), "nervix-local");
        assert_service_port(&bootstrap, "grpc", GRPC_PORT, Some(31390));
        assert_service_port(&bootstrap, "web-console", WEB_CONSOLE_PORT, Some(31420));

        let node_services = (0..cluster.spec.normalized_replicas())
            .map(|ordinal| node_local_service(&cluster, access, ordinal).name_any())
            .collect::<Vec<_>>();

        assert_eq!(
            node_services,
            vec![
                "nervix-local-node-1".to_string(),
                "nervix-local-node-2".to_string(),
                "nervix-local-node-3".to_string()
            ]
        );
    }

    #[test]
    fn startup_script_bootstraps_only_first_node() {
        let script = startup_script(&cluster(), "");

        assert!(script.contains("--allow-bootstrap"));
        assert!(script.contains("--cluster-bootstrap-host nervix-0.nervix-headless.${POD_NAMESPACE}.svc.cluster.local:47395"));
        assert!(script.contains("--web-console-listen-addr 0.0.0.0:47420"));
        assert!(
            script.contains("--web-console-advertise-addr \"${HOST_IP}:$((31421 + ordinal))\"")
        );
    }

    #[test]
    fn rendered_pods_name_the_native_session_server_and_advertise_their_node_ports() {
        let set = stateful_set(&cluster(), StatefulSetMode::Running);
        let pod = set.spec.unwrap().template.spec.unwrap();
        let container = &pod.containers[0];

        for ordinal in 0..3 {
            let arguments = startup_arguments(container, ordinal);
            let value_of = |name: &str| {
                let position = arguments
                    .iter()
                    .position(|argument| argument == name)
                    .unwrap_or_else(|| panic!("the rendered command omits {name}"));
                arguments[position + 1].as_str()
            };
            assert_eq!(
                value_of("--client-session-grpc-server-http-listen-addr"),
                "0.0.0.0:47391"
            );
            assert_eq!(
                value_of("--client-session-grpc-server-transport-mode"),
                "http"
            );
            assert_eq!(
                value_of("--client-session-grpc-server-http-advertise-addr"),
                format!("127.0.0.1:{}", 31391 + ordinal),
            );
        }
    }

    #[test]
    fn rendered_pods_bind_the_named_endpoint_listeners_to_their_container_ports() {
        let set = stateful_set(&cluster(), StatefulSetMode::Running);
        let pod = set.spec.unwrap().template.spec.unwrap();
        let container = &pod.containers[0];

        for ordinal in 0..3 {
            let arguments = startup_arguments(container, ordinal);
            for (name, port) in [
                ("--endpoint-http-listen-addr", HTTP_PORT),
                ("--endpoint-https-listen-addr", HTTPS_PORT),
            ] {
                let position = arguments
                    .iter()
                    .position(|argument| argument == name)
                    .unwrap_or_else(|| panic!("the rendered command omits {name}"));
                assert_eq!(arguments[position + 1], format!("0.0.0.0:{port}"));
            }
        }
    }

    #[test]
    fn startup_passes_shared_and_overridden_tags_to_the_matching_pod() {
        let spec = serde_yaml::from_str(
            "image: nervix:test\nnodeTags: {pool: general, zone: local}\nnodes:\n  - name: node-2\n    tags: {pool: analytics, role: 'data jobs=active'}\n",
        )
        .expect("a tag example deserializes");
        let cluster = NervixCluster::new("nervix", spec);
        let set = stateful_set(&cluster, StatefulSetMode::Running);
        let pod = set.spec.unwrap().template.spec.unwrap();
        let container = &pod.containers[0];

        assert_eq!(
            startup_node_tags(container, 0).as_deref(),
            Some("pool=general,zone=local")
        );
        assert_eq!(
            startup_node_tags(container, 1).as_deref(),
            Some("pool=analytics,role=data jobs=active,zone=local")
        );
        assert_eq!(
            startup_node_tags(container, 2).as_deref(),
            Some("pool=general,zone=local")
        );
    }

    #[test]
    fn changing_per_node_tags_changes_the_template_and_passes_literal_text() {
        let mut cluster = cluster();
        let before = stateful_set(&cluster, StatefulSetMode::Running)
            .spec
            .unwrap()
            .template;
        let value = "QA team's jobs $(HOST_IP) cost=$4";
        cluster.spec.nodes.push(crate::api::NodeSpec {
            name: "node-2".into(),
            tags: BTreeMap::from([("role".into(), value.into())]),
        });
        let after = stateful_set(&cluster, StatefulSetMode::Running)
            .spec
            .unwrap()
            .template;
        assert_ne!(before, after);
        let container = &after.spec.unwrap().containers[0];
        assert_eq!(startup_node_tags(container, 0), None);
        assert_eq!(
            startup_node_tags(container, 1),
            Some(format!("role={value}"))
        );
        assert!(container.env.as_ref().unwrap().iter().any(|env| {
            env.value.as_deref() == Some("role=QA team's jobs $$(HOST_IP) cost=$$4")
        }));
    }

    fn startup_arguments(container: &Container, ordinal: u32) -> Vec<String> {
        let command = container.command.as_ref().expect("the pod has a command");
        // Keep the generated script but record the arguments in place of starting a server.
        let script = command[2].replacen("exec /usr/local/bin/nervix-server", "printf '%s\\n'", 1);
        let mut shell = std::process::Command::new(&command[0]);
        shell.args([&command[1], &script]);
        shell.env("HOSTNAME", format!("nervix-{ordinal}"));
        shell.env("HOST_IP", "127.0.0.1");
        shell.env("POD_NAMESPACE", "nervix");
        for env in container.env.iter().flatten() {
            if let Some(value) = &env.value {
                // Kubernetes resolves its own dollar escapes before starting the command.
                shell.env(&env.name, value.replace("$$", "$"));
            }
        }
        let output = shell.output().expect("the generated startup command ran");
        assert!(output.status.success(), "{output:?}");
        String::from_utf8(output.stdout)
            .expect("the arguments are text")
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn startup_node_tags(container: &Container, ordinal: u32) -> Option<String> {
        let arguments = startup_arguments(container, ordinal);
        let mut arguments = arguments.iter();
        while let Some(argument) = arguments.next() {
            if argument == "--node-tags" {
                return arguments.next().cloned();
            }
        }
        None
    }

    #[test]
    fn startup_script_seeds_no_cluster_parameter() {
        let mut cluster = cluster();
        cluster
            .spec
            .initial_cluster_parameters
            .runtime_state_replica_count = Some(2);

        let script = startup_script(&cluster, "");

        assert!(!script.contains("--runtime-state-replica-count"));
        assert!(!script.contains("RUNTIME_STATE_REPLICA_COUNT"));
    }

    #[test]
    fn pods_start_the_same_whatever_the_requested_parameters_and_the_scale() {
        let mut requested = cluster();
        requested
            .spec
            .initial_cluster_parameters
            .runtime_state_replica_count = Some(2);
        let mut scaled = cluster();
        scaled.spec.replicas = 5;

        for mode in [
            StatefulSetMode::Initializing,
            StatefulSetMode::RemovingCredentials,
            StatefulSetMode::Running,
        ] {
            let template = |cluster: &NervixCluster| {
                stateful_set(cluster, mode)
                    .spec
                    .expect("stateful set spec exists")
                    .template
            };

            assert_eq!(template(&requested), template(&cluster()));
            assert_eq!(template(&scaled), template(&cluster()));
        }
    }

    #[test]
    fn the_initial_credential_command_passes_its_statement_as_an_argument() {
        let command =
            initial_credential_cli_command("ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2;");

        assert_eq!(
            command,
            vec![
                "/bin/sh".to_string(),
                "-ec".to_string(),
                "NERVIX_PASSWORD=\"${NERVIX_INITIAL_USER_PASSWORD}\" exec \
                 /usr/local/bin/nervix-cli --server http://127.0.0.1:47391 --command \"$1\""
                    .to_string(),
                "nervix-cli".to_string(),
                "ALTER CLUSTER SET RUNTIME_STATE_REPLICA_COUNT = 2;".to_string(),
            ]
        );
    }

    #[test]
    fn startup_script_passes_each_node_its_interconnect_credentials() {
        let script = startup_script(&cluster(), "");

        assert!(script.contains("--interconnect-tls-ca /etc/nervix/interconnect/ca.pem"));
        assert!(
            script.contains("--interconnect-tls-cert \"/etc/nervix/interconnect/${node_id}.crt\"")
        );
        assert!(
            script.contains("--interconnect-tls-key \"/etc/nervix/interconnect/${node_id}.key\"")
        );
        assert!(script.contains("--interconnect-advertise-addr \"${pod_fqdn}:47395\""));
    }

    #[test]
    fn pods_mount_the_interconnect_credentials_read_only() {
        let stateful_set = stateful_set(&cluster(), StatefulSetMode::Running);
        let pod = stateful_set
            .spec
            .expect("stateful set spec exists")
            .template
            .spec
            .expect("pod spec exists");

        let volume = pod
            .volumes
            .as_ref()
            .and_then(|volumes| {
                volumes
                    .iter()
                    .find(|volume| volume.name == "interconnect-tls")
            })
            .expect("the pod has an interconnect TLS volume");
        let secret = volume.secret.as_ref().expect("the volume is a Secret");
        assert_eq!(
            secret.secret_name.as_deref(),
            Some("nervix-interconnect-tls")
        );
        assert_eq!(secret.default_mode, Some(0o440));
        assert_eq!(secret.items, None);

        let mount = pod.containers[0]
            .volume_mounts
            .as_ref()
            .and_then(|mounts| mounts.iter().find(|mount| mount.name == "interconnect-tls"))
            .expect("the container mounts the interconnect TLS volume");
        assert_eq!(mount.mount_path, "/etc/nervix/interconnect");
        assert_eq!(mount.read_only, Some(true));
    }

    #[test]
    fn pods_outlast_their_shutdown_timeout_before_they_are_killed() {
        let stateful_set = stateful_set(&cluster(), StatefulSetMode::Running);
        let pod = stateful_set
            .spec
            .expect("stateful set spec exists")
            .template
            .spec
            .expect("pod spec exists");
        let script = startup_script(&cluster(), "");

        assert!(script.contains("--shutdown-timeout 600s"));
        assert_eq!(pod.termination_grace_period_seconds, Some(720));
    }

    #[test]
    fn a_node_that_exits_on_an_error_reports_its_log_tail_as_its_termination_message() {
        let stateful_set = stateful_set(&cluster(), StatefulSetMode::Running);
        let container = &stateful_set
            .spec
            .expect("stateful set spec exists")
            .template
            .spec
            .expect("pod spec exists")
            .containers[0];

        assert_eq!(
            container.termination_message_policy.as_deref(),
            Some("FallbackToLogsOnError")
        );
    }

    #[test]
    fn default_pods_get_a_3gi_memory_limit_and_a_20gi_volume() {
        let spec: NervixClusterSpec =
            serde_json::from_value(serde_json::json!({ "image": "ghcr.io/nervix-io/nervix:test" }))
                .expect("a spec with only an image deserializes");
        let stateful_set = stateful_set(
            &NervixCluster::new("nervix", spec),
            StatefulSetMode::Running,
        );
        let spec = stateful_set.spec.expect("stateful set spec exists");

        let resources = spec.template.spec.expect("pod spec exists").containers[0]
            .resources
            .clone()
            .expect("the container has resources");
        assert_eq!(
            resources.limits.expect("limits exist")["memory"],
            Quantity("3Gi".to_string())
        );
        assert_eq!(
            resources.requests.expect("requests exist")["memory"],
            Quantity("512Mi".to_string())
        );

        let claim = &spec.volume_claim_templates.expect("claim templates exist")[0];
        let storage = claim
            .spec
            .as_ref()
            .and_then(|spec| spec.resources.as_ref())
            .and_then(|resources| resources.requests.as_ref())
            .and_then(|requests| requests.get("storage"))
            .expect("the claim requests storage");
        assert_eq!(storage, &Quantity("20Gi".to_string()));
    }

    #[test]
    fn initialization_uses_one_replica_and_secret_backed_authenticated_readiness() {
        let stateful_set = stateful_set(&cluster(), StatefulSetMode::Initializing);
        let spec = stateful_set.spec.expect("stateful set spec exists");
        assert_eq!(spec.replicas, Some(1));

        let container = &spec.template.spec.expect("pod spec exists").containers[0];
        let password_env = container
            .env
            .as_ref()
            .and_then(|env| {
                env.iter()
                    .find(|env| env.name == "NERVIX_INITIAL_USER_PASSWORD")
            })
            .expect("initial password environment variable exists");
        let secret_ref = password_env
            .value_from
            .as_ref()
            .and_then(|source| source.secret_key_ref.as_ref())
            .expect("initial password comes from a Secret");
        assert_eq!(secret_ref.name, "nervix-initial-password");
        assert_eq!(secret_ref.key, "password");

        let probe_command = container
            .readiness_probe
            .as_ref()
            .and_then(|probe| probe.exec.as_ref())
            .and_then(|action| action.command.as_ref())
            .expect("initialization uses an exec readiness probe")
            .join(" ");
        assert!(probe_command.contains("/usr/local/bin/nervix-cli"));
        assert!(probe_command.contains("SHOW CLUSTER STATUS;"));
        assert!(probe_command.contains("NERVIX_PASSWORD=\"${NERVIX_INITIAL_USER_PASSWORD}\""));
    }

    #[test]
    fn credentials_are_removed_from_one_replica_before_normal_scale_up() {
        let cluster = cluster();
        let removing_credentials = stateful_set(&cluster, StatefulSetMode::RemovingCredentials);
        let removing_spec = removing_credentials
            .spec
            .expect("credential-removal StatefulSet spec exists");
        assert_eq!(removing_spec.replicas, Some(1));
        assert_no_initial_password(&removing_spec.template);
        assert!(
            removing_spec.template.spec.unwrap().containers[0]
                .readiness_probe
                .as_ref()
                .is_some_and(|probe| probe.http_get.is_some())
        );

        let running = stateful_set(&cluster, StatefulSetMode::Running);
        let running_spec = running.spec.expect("running StatefulSet spec exists");
        assert_eq!(running_spec.replicas, Some(3));
        assert_no_initial_password(&running_spec.template);
    }

    #[test]
    fn status_includes_per_node_web_console_advertise_address() {
        let status = status(
            &cluster(),
            3,
            Some(NervixClusterInitializationPhase::Initialized),
            None,
            Vec::new(),
            Vec::new(),
        );

        assert_eq!(
            status.nodes[0].web_console_advertise_address,
            "$(HOST_IP):31421"
        );
        assert_eq!(
            status.nodes[2].web_console_advertise_address,
            "$(HOST_IP):31423"
        );
        assert_eq!(
            status.initialization_phase,
            Some(NervixClusterInitializationPhase::Initialized)
        );
    }

    fn cluster() -> NervixCluster {
        NervixCluster::new(
            "nervix",
            NervixClusterSpec {
                image: "ghcr.io/nervix-io/nervix:test".to_string(),
                replicas: 3,
                cluster_id: Some("nervix-kube".to_string()),
                initial_user_password_secret_ref: Some(SecretKeyRef {
                    name: "nervix-initial-password".to_string(),
                    key: "password".to_string(),
                }),
                initial_cluster_parameters: Default::default(),
                node_tags: Default::default(),
                nodes: Vec::new(),
                storage: "20Gi".to_string(),
                log_filter: None,
                fatal_shutdown_timeout_seconds: None,
                local_access: Some(LocalAccessSpec {
                    enabled: true,
                    bootstrap_grpc_node_port: 31390,
                    bootstrap_web_console_node_port: 31420,
                    bootstrap_observability_node_port: 31090,
                    first_node_grpc_node_port: 31391,
                    first_node_web_console_node_port: 31421,
                    first_node_observability_node_port: 31091,
                }),
                resources: Default::default(),
            },
        )
    }

    fn assert_service_port(service: &Service, name: &str, port: i32, node_port: Option<i32>) {
        let service_port = service
            .spec
            .as_ref()
            .and_then(|spec| spec.ports.as_ref())
            .and_then(|ports| {
                ports
                    .iter()
                    .find(|service_port| service_port.name.as_deref() == Some(name))
            })
            .expect("service port exists");

        assert_eq!(service_port.port, port);
        assert_eq!(service_port.node_port, node_port);
    }

    fn assert_no_initial_password(template: &PodTemplateSpec) {
        let container = &template.spec.as_ref().expect("pod spec exists").containers[0];
        assert!(container.env.as_ref().is_none_or(|env| {
            env.iter()
                .all(|env| env.name != "NERVIX_INITIAL_USER_PASSWORD")
        }));
    }
}
