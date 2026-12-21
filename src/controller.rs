use std::{collections::BTreeSet, sync::Arc, time::Duration};

use futures::StreamExt;
use k8s_openapi::{
    api::{
        apps::v1::StatefulSet,
        core::v1::{Pod, Secret, Service},
    },
    apimachinery::pkg::apis::meta::v1::{Condition, Time},
    jiff::Timestamp,
};
use kube::{
    Api, Client, ResourceExt,
    api::{ListParams, Patch, PatchParams, PostParams},
    runtime::{Controller, controller::Action, watcher::Config},
};
use serde_json::json;
use thiserror::Error;
use time::OffsetDateTime;
use tracing::{error, info, instrument, warn};

use crate::{
    api::{ClusterParameters, CredentialReload, NervixCluster, NervixClusterInitializationPhase},
    credential_reload::{self, CredentialsReport, NodeContainers, TlsListenerProbe},
    initial_parameters::{self, BootstrapPodCli, Commitment},
    interconnect_tls::{self, ClusterAuthority, CredentialsError},
    manifests::{self, StatefulSetMode},
    node_tags::{NodeTagArguments, NodeTagsError},
};

/// How soon the operator tries again to commit the initial cluster parameters after an attempt
/// left them uncommitted.
const UNCOMMITTED_PARAMETERS_RETRY: Duration = Duration::from_secs(10);
/// How soon the operator reconciles a cluster again when nothing waits.
const RECONCILE_INTERVAL: Duration = Duration::from_secs(30);
const NODE_TAGS_CONDITION: &str = "NodeTagsValid";

#[derive(Clone)]
struct Context {
    client: Client,
}

#[derive(Debug, Error)]
pub enum Error {
    #[error("missing namespace for NervixCluster {0}")]
    MissingNamespace(String),
    #[error(transparent)]
    Credentials(#[from] CredentialsError),
    #[error(transparent)]
    Kube(#[from] kube::Error),
}

pub async fn run(client: Client) -> anyhow::Result<()> {
    let clusters = Api::<NervixCluster>::all(client.clone());
    let services = Api::<Service>::all(client.clone());
    let stateful_sets = Api::<StatefulSet>::all(client.clone());
    let context = Arc::new(Context { client });

    Controller::new(clusters, Config::default())
        .owns(services, Config::default())
        .owns(stateful_sets, Config::default())
        .run(reconcile, error_policy, context)
        .for_each(|result| async move {
            match result {
                Ok((object, _action)) => {
                    info!(cluster = %object.name, "reconciled NervixCluster");
                }
                Err(error) => {
                    error!(%error, "reconcile failed");
                }
            }
        })
        .await;

    Ok(())
}

#[instrument(skip(cluster, context), fields(cluster = %cluster.name_any()))]
async fn reconcile(cluster: Arc<NervixCluster>, context: Arc<Context>) -> Result<Action, Error> {
    let namespace = cluster
        .namespace()
        .ok_or_else(|| Error::MissingNamespace(cluster.name_any()))?;
    let client = context.client.clone();
    let clusters = Api::<NervixCluster>::namespaced(client.clone(), &namespace);
    let tags = match NodeTagArguments::from_spec(&cluster.spec) {
        Ok(tags) => tags,
        Err(error) => {
            report_invalid_node_tags(&clusters, &cluster, &error).await?;
            return Ok(Action::await_change());
        }
    };
    let services = Api::<Service>::namespaced(client.clone(), &namespace);
    let secrets = Api::<Secret>::namespaced(client.clone(), &namespace);
    let stateful_sets = Api::<StatefulSet>::namespaced(client.clone(), &namespace);
    let pods = Api::<Pod>::namespaced(client, &namespace);
    let apply = PatchParams::apply("nervix-k8s-operator").force();

    apply_service(&services, &apply, manifests::headless_service(&cluster)).await?;
    apply_service(&services, &apply, manifests::cluster_service(&cluster)).await?;

    if let Some(access) = cluster
        .spec
        .local_access
        .as_ref()
        .filter(|access| access.enabled)
    {
        let mut desired_local_services = BTreeSet::new();
        desired_local_services.insert(format!("{}-local", cluster.name_any()));

        apply_service(
            &services,
            &apply,
            manifests::bootstrap_local_service(&cluster, access),
        )
        .await?;

        for ordinal in 0..cluster.spec.normalized_replicas() {
            tokio::task::consume_budget().await;
            let service = manifests::node_local_service(&cluster, access, ordinal);
            desired_local_services.insert(service.name_any());
            apply_service(&services, &apply, service).await?;
        }

        prune_local_services(&services, &cluster, &desired_local_services).await?;
    } else {
        prune_local_services(&services, &cluster, &BTreeSet::new()).await?;
    }

    // Every pod mounts the credentials Secret, so it holds a certificate for every node before
    // the StatefulSet runs one.
    let authority = cluster_authority(&secrets, &cluster).await?;
    let current_credentials = secrets
        .get_opt(&interconnect_tls::credentials_secret_name(&cluster))
        .await?;
    let credentials = authority.credentials_secret(
        &cluster,
        &namespace,
        current_credentials.as_ref(),
        OffsetDateTime::now_utc(),
    )?;
    secrets
        .patch(&credentials.name_any(), &apply, &Patch::Apply(&credentials))
        .await?;

    let initialization_phase = initialization_phase(&cluster);
    let committed_parameters = cluster
        .status
        .as_ref()
        .and_then(|status| status.initial_cluster_parameters.clone());
    let stateful_set_mode = stateful_set_mode(initialization_phase);
    let stateful_set = manifests::stateful_set(&cluster, stateful_set_mode, &tags);
    let stateful_set_name = stateful_set.name_any();
    let desired_stateful_set_replicas = stateful_set
        .spec
        .as_ref()
        .and_then(|spec| spec.replicas)
        .unwrap_or_default();
    stateful_sets
        .patch(&stateful_set_name, &apply, &Patch::Apply(&stateful_set))
        .await?;

    let observed_stateful_set = stateful_sets.get(&stateful_set_name).await?;
    let ready_replicas = observed_stateful_set
        .status
        .as_ref()
        .and_then(|status| status.ready_replicas)
        .unwrap_or_default();

    let renewals = finish_renewals(&clusters, &cluster, &pods, &credentials).await?;

    if stateful_set_rollout_complete(&observed_stateful_set, desired_stateful_set_replicas) {
        match initialization_phase {
            Some(NervixClusterInitializationPhase::Initializing) => {
                // The bootstrap pod is ready, so it accepted the initial credential, which it holds
                // until the credential is removed: commit the requested parameters before that.
                let requested = &cluster.spec.initial_cluster_parameters;
                let cli = BootstrapPodCli::new(pods.clone(), manifests::pod_name(&cluster, 0));
                let commitment = initial_parameters::commit(&cli, &requested.assignments()).await;
                if let Commitment::Uncommitted { reason } = commitment {
                    warn!(%reason, "the initial cluster parameters are not committed yet");
                    patch_status(
                        &clusters,
                        &cluster,
                        ready_replicas,
                        Initialization {
                            phase: Some(NervixClusterInitializationPhase::Initializing),
                            committed_parameters,
                            uncommitted_reason: Some(&reason),
                        },
                        &renewals,
                    )
                    .await?;
                    return Ok(Action::requeue(UNCOMMITTED_PARAMETERS_RETRY));
                }
                patch_status(
                    &clusters,
                    &cluster,
                    ready_replicas,
                    Initialization {
                        phase: Some(NervixClusterInitializationPhase::RemovingCredentials),
                        committed_parameters: Some(requested.clone()),
                        uncommitted_reason: None,
                    },
                    &renewals,
                )
                .await?;
                apply_stateful_set(
                    &stateful_sets,
                    &apply,
                    manifests::stateful_set(&cluster, StatefulSetMode::RemovingCredentials, &tags),
                )
                .await?;
                return Ok(Action::requeue(Duration::from_secs(2)));
            }
            Some(NervixClusterInitializationPhase::RemovingCredentials) => {
                patch_status(
                    &clusters,
                    &cluster,
                    ready_replicas,
                    Initialization {
                        phase: Some(NervixClusterInitializationPhase::Initialized),
                        committed_parameters,
                        uncommitted_reason: None,
                    },
                    &renewals,
                )
                .await?;
                apply_stateful_set(
                    &stateful_sets,
                    &apply,
                    manifests::stateful_set(&cluster, StatefulSetMode::Running, &tags),
                )
                .await?;
                return Ok(Action::requeue(Duration::from_secs(2)));
            }
            Some(NervixClusterInitializationPhase::Initialized) | None => {}
        }
    }

    patch_status(
        &clusters,
        &cluster,
        ready_replicas,
        Initialization {
            phase: initialization_phase,
            committed_parameters,
            uncommitted_reason: None,
        },
        &renewals,
    )
    .await?;

    if renewals.pending() {
        return Ok(Action::requeue(credential_reload::PENDING_REQUEUE));
    }
    Ok(Action::requeue(RECONCILE_INTERVAL))
}

/// What a status update reports about the cluster's initialization.
struct Initialization<'a> {
    phase: Option<NervixClusterInitializationPhase>,
    /// The parameters the operator committed while it initialized the cluster.
    committed_parameters: Option<ClusterParameters>,
    /// Why this reconcile's attempt left the requested initial parameters uncommitted.
    uncommitted_reason: Option<&'a str>,
}

fn error_policy(_cluster: Arc<NervixCluster>, error: &Error, _context: Arc<Context>) -> Action {
    error!(%error, "scheduling retry after reconcile error");
    Action::requeue(Duration::from_secs(10))
}

/// The CA of `cluster`, generated and stored the first time the cluster is reconciled.
async fn cluster_authority(
    secrets: &Api<Secret>,
    cluster: &NervixCluster,
) -> Result<ClusterAuthority, Error> {
    let name = interconnect_tls::authority_secret_name(cluster);
    if let Some(secret) = secrets.get_opt(&name).await? {
        return Ok(ClusterAuthority::from_secret(&secret)?);
    }

    let authority = ClusterAuthority::generate(OffsetDateTime::now_utc())?;
    match secrets
        .create(&PostParams::default(), &authority.secret(cluster))
        .await
    {
        Ok(_) => Ok(authority),
        // Another reconcile stored a CA first; every node must trust that one.
        Err(kube::Error::Api(error)) if error.code == 409 => {
            let secret = secrets.get(&name).await?;
            Ok(ClusterAuthority::from_secret(&secret)?)
        }
        Err(error) => Err(error.into()),
    }
}

/// Brings every running node of `cluster` onto the credentials in `credentials_secret`, the
/// credentials Secret this reconcile applied; see `credential_reload`. Records every signal in the
/// cluster's status before it sends it.
async fn finish_renewals(
    clusters: &Api<NervixCluster>,
    cluster: &NervixCluster,
    pods: &Api<Pod>,
    credentials_secret: &Secret,
) -> Result<CredentialsReport, Error> {
    let name = cluster.name_any();
    // The stored status rather than the cached one, so that a reconcile that follows another before
    // its status reached the cache still finds that reconcile's signals.
    let latest = clusters.get_status(&name).await?;
    let recorded = match latest.status {
        Some(status) => status.credential_reloads,
        None => Vec::new(),
    };
    let selector = ListParams::default().labels(&manifests::pod_selector(cluster));
    let listed = match pods.list(&selector).await {
        Ok(listed) => listed,
        Err(error) => {
            // Checking the nodes never holds up the rest of the reconcile.
            warn!(
                %error,
                "could not list the cluster's pods, so the operator cannot check that its nodes \
                 present their interconnect certificates"
            );
            return Ok(CredentialsReport::unverified(recorded));
        }
    };
    let targets = credential_reload::targets(cluster, credentials_secret, &listed.items)?;
    let shell = NodeContainers::new(pods.clone());
    let plan = credential_reload::plan(
        &shell,
        &TlsListenerProbe::new(),
        &targets,
        &recorded,
        Timestamp::now(),
    )
    .await;
    if plan.signals() && !record_credential_reloads(clusters, &name, &plan.records()).await? {
        warn!(
            "the NervixCluster CRD does not keep status.credentialReloads, so the operator \
             cannot keep from signalling a node that does not adopt its credentials more than \
             once a minute; apply the current CRD"
        );
    }
    Ok(plan.signal(&shell).await)
}

/// Stores `records` as the credential reloads in the status of the NervixCluster `name`, and says
/// whether the stored status keeps them: a CRD from before they existed drops them.
async fn record_credential_reloads(
    clusters: &Api<NervixCluster>,
    name: &str,
    records: &[CredentialReload],
) -> Result<bool, Error> {
    let stored = clusters
        .patch_status(
            name,
            &PatchParams::default(),
            &Patch::Merge(json!({ "status": { "credentialReloads": records } })),
        )
        .await?;
    let stored = match stored.status {
        Some(status) => status.credential_reloads,
        None => Vec::new(),
    };
    Ok(json!(stored) == json!(records))
}

async fn apply_service(
    services: &Api<Service>,
    apply: &PatchParams,
    service: Service,
) -> Result<(), Error> {
    services
        .patch(&service.name_any(), apply, &Patch::Apply(&service))
        .await?;
    Ok(())
}

async fn apply_stateful_set(
    stateful_sets: &Api<StatefulSet>,
    apply: &PatchParams,
    stateful_set: StatefulSet,
) -> Result<(), Error> {
    stateful_sets
        .patch(
            &stateful_set.name_any(),
            apply,
            &Patch::Apply(&stateful_set),
        )
        .await?;
    Ok(())
}

/// Writes the whole status. A merge patch replaces each list it names, so every condition and
/// record the status keeps is part of it.
async fn patch_status(
    clusters: &Api<NervixCluster>,
    cluster: &NervixCluster,
    ready_replicas: i32,
    initialization: Initialization<'_>,
    renewals: &CredentialsReport,
) -> Result<(), Error> {
    let state = initial_parameters::condition_state(
        &cluster.spec.initial_cluster_parameters,
        initialization.committed_parameters.as_ref(),
        initialization.phase,
        initialization.uncommitted_reason,
    );
    let previous_conditions = match &cluster.status {
        Some(status) => status.conditions.as_slice(),
        None => &[],
    };
    let now = Time(Timestamp::now());
    let mut conditions = initial_parameters::conditions(
        previous_conditions,
        state,
        cluster.metadata.generation,
        now.clone(),
    );
    conditions.push(renewals.condition(previous_conditions, cluster.metadata.generation, now));
    let status = manifests::status(
        cluster,
        ready_replicas,
        initialization.phase,
        initialization.committed_parameters,
        conditions,
        renewals.records().to_vec(),
    );
    clusters
        .patch_status(
            &cluster.name_any(),
            &PatchParams::default(),
            &Patch::Merge(json!({ "status": status })),
        )
        .await?;
    Ok(())
}

async fn report_invalid_node_tags(
    clusters: &Api<NervixCluster>,
    cluster: &NervixCluster,
    error: &NodeTagsError,
) -> Result<(), Error> {
    let previous = cluster
        .status
        .as_ref()
        .map(|status| status.conditions.as_slice())
        .unwrap_or_default();
    let conditions = node_tag_refusal_conditions(
        previous,
        cluster.metadata.generation,
        error,
        Time(Timestamp::now()),
    );
    if conditions != previous {
        clusters
            .patch_status(
                &cluster.name_any(),
                &PatchParams::default(),
                &Patch::Merge(json!({ "status": { "conditions": conditions } })),
            )
            .await?;
    }
    Ok(())
}

fn node_tag_refusal_conditions(
    previous: &[Condition],
    generation: Option<i64>,
    error: &NodeTagsError,
    now: Time,
) -> Vec<Condition> {
    let mut refusal = Condition {
        type_: NODE_TAGS_CONDITION.to_string(),
        status: "False".to_string(),
        reason: "InvalidNodeTags".to_string(),
        message: error.to_string(),
        observed_generation: generation,
        last_transition_time: now,
    };
    let mut conditions = previous.to_vec();
    if let Some(condition) = conditions
        .iter_mut()
        .find(|c| c.type_ == NODE_TAGS_CONDITION)
    {
        if condition.status == refusal.status {
            refusal.last_transition_time = condition.last_transition_time.clone();
        }
        *condition = refusal;
    } else {
        conditions.push(refusal);
    }
    conditions
}

fn initialization_phase(cluster: &NervixCluster) -> Option<NervixClusterInitializationPhase> {
    match cluster
        .status
        .as_ref()
        .and_then(|status| status.initialization_phase)
    {
        Some(NervixClusterInitializationPhase::RemovingCredentials) => {
            Some(NervixClusterInitializationPhase::RemovingCredentials)
        }
        Some(NervixClusterInitializationPhase::Initialized) => {
            Some(NervixClusterInitializationPhase::Initialized)
        }
        Some(NervixClusterInitializationPhase::Initializing) | None
            if cluster.spec.initial_user_password_secret_ref.is_some() =>
        {
            Some(NervixClusterInitializationPhase::Initializing)
        }
        Some(NervixClusterInitializationPhase::Initializing) | None => None,
    }
}

fn stateful_set_mode(
    initialization_phase: Option<NervixClusterInitializationPhase>,
) -> StatefulSetMode {
    match initialization_phase {
        Some(NervixClusterInitializationPhase::Initializing) => StatefulSetMode::Initializing,
        Some(NervixClusterInitializationPhase::RemovingCredentials) => {
            StatefulSetMode::RemovingCredentials
        }
        Some(NervixClusterInitializationPhase::Initialized) | None => StatefulSetMode::Running,
    }
}

fn stateful_set_rollout_complete(stateful_set: &StatefulSet, desired_replicas: i32) -> bool {
    let Some(status) = &stateful_set.status else {
        return false;
    };
    let generation = stateful_set.metadata.generation.unwrap_or_default();

    status.observed_generation.unwrap_or_default() >= generation
        && status.replicas == desired_replicas
        && status.ready_replicas == Some(desired_replicas)
        && status.updated_replicas == Some(desired_replicas)
        && status.current_revision.is_some()
        && status.current_revision == status.update_revision
}

async fn delete_service_if_exists(services: &Api<Service>, name: &str) -> Result<(), Error> {
    match services.delete(name, &Default::default()).await {
        Ok(_) => Ok(()),
        Err(kube::Error::Api(error)) if error.code == 404 => Ok(()),
        Err(error) => Err(error.into()),
    }
}

async fn prune_local_services(
    services: &Api<Service>,
    cluster: &NervixCluster,
    desired: &BTreeSet<String>,
) -> Result<(), Error> {
    let params = ListParams::default().labels(&format!(
        "app.kubernetes.io/instance={},app.kubernetes.io/component=local-access",
        cluster.name_any()
    ));

    for service in services.list(&params).await? {
        tokio::task::consume_budget().await;
        let name = service.name_any();
        if !desired.contains(&name) {
            delete_service_if_exists(services, &name).await?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use k8s_openapi::{
        api::apps::v1::StatefulSetStatus, apimachinery::pkg::apis::meta::v1::ObjectMeta,
    };
    use kube::client::Body;

    use crate::api::{NervixClusterSpec, NervixClusterStatus, SecretKeyRef};

    use super::*;

    #[tokio::test]
    async fn invalid_node_tags_update_only_the_resource_status() {
        let mut cluster = cluster();
        cluster.metadata.namespace = Some("nervix".to_string());
        cluster.metadata.generation = Some(4);
        cluster
            .spec
            .node_tags
            .insert("pool".to_string(), "two,values".to_string());
        let response = serde_json::to_vec(&cluster).expect("the resource serializes");
        let service = tower::service_fn(move |request: http::Request<Body>| {
            let response = response.clone();
            async move {
                assert_eq!(request.method(), http::Method::PATCH);
                assert_eq!(
                    request.uri().path(),
                    "/apis/nervix.io/v1alpha1/namespaces/nervix/nervixclusters/nervix/status"
                );
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("a status patch body");
                let patch: serde_json::Value =
                    serde_json::from_slice(&body).expect("the patch is JSON");
                let condition = &patch["status"]["conditions"][0];
                assert_eq!(condition["type"], NODE_TAGS_CONDITION);
                assert_eq!(condition["status"], "False");
                assert_eq!(condition["observedGeneration"], 4);
                assert!(condition["message"].as_str().unwrap().contains("\"pool\""));
                Ok::<_, Infallible>(http::Response::new(Body::from(response)))
            }
        });
        let client = Client::new(service, "nervix");
        let action = reconcile(Arc::new(cluster), Arc::new(Context { client }))
            .await
            .expect("the controller reports the refusal");
        assert_eq!(action, Action::await_change());
    }

    /// A client whose API server answers one status patch of the NervixCluster `nervix` with
    /// `stored`, after checking that the patch carries `records` as the credential reloads.
    fn status_api(stored: NervixCluster, records: Vec<CredentialReload>) -> Api<NervixCluster> {
        let response = serde_json::to_vec(&stored).expect("the resource serializes");
        let service = tower::service_fn(move |request: http::Request<Body>| {
            let response = response.clone();
            let records = records.clone();
            async move {
                assert_eq!(request.method(), http::Method::PATCH);
                assert_eq!(
                    request.uri().path(),
                    "/apis/nervix.io/v1alpha1/namespaces/nervix/nervixclusters/nervix/status"
                );
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("a status patch body");
                let patch: serde_json::Value =
                    serde_json::from_slice(&body).expect("the patch is JSON");
                assert_eq!(
                    patch,
                    json!({ "status": { "credentialReloads": records } }),
                    "the patch changes only the credential reloads"
                );
                Ok::<_, Infallible>(http::Response::new(Body::from(response)))
            }
        });
        Api::namespaced(Client::new(service, "nervix"), "nervix")
    }

    fn reload() -> CredentialReload {
        CredentialReload {
            node: "node-2".to_string(),
            pod_uid: "5f0c1d2e-3a4b-4c5d-8e6f-7a8b9c0d1e2f".to_string(),
            certificate_sha256: "ab".repeat(32),
            signaled_at: Time("2026-05-01T00:00:00Z".parse().unwrap()),
            signals: 1,
        }
    }

    #[tokio::test]
    async fn the_recorded_reloads_are_confirmed_by_the_stored_status() {
        let mut stored = cluster();
        stored.metadata.namespace = Some("nervix".to_string());
        stored.status = Some(NervixClusterStatus {
            credential_reloads: vec![reload()],
            ..Default::default()
        });
        let clusters = status_api(stored, vec![reload()]);

        let kept = record_credential_reloads(&clusters, "nervix", &[reload()])
            .await
            .expect("the status is patched");

        assert!(kept);
    }

    #[tokio::test]
    async fn a_crd_that_drops_the_records_is_detected() {
        let mut stored = cluster();
        stored.metadata.namespace = Some("nervix".to_string());
        stored.status = Some(NervixClusterStatus::default());
        let clusters = status_api(stored, vec![reload()]);

        let kept = record_credential_reloads(&clusters, "nervix", &[reload()])
            .await
            .expect("the status is patched");

        assert!(!kept);
    }

    #[tokio::test]
    async fn the_status_keeps_every_condition_and_the_credential_reloads() {
        let mut cluster = cluster();
        cluster.metadata.namespace = Some("nervix".to_string());
        cluster.metadata.generation = Some(3);
        cluster
            .spec
            .initial_cluster_parameters
            .runtime_state_replica_count = Some(2);
        let response = serde_json::to_vec(&cluster).expect("the resource serializes");
        let service = tower::service_fn(move |request: http::Request<Body>| {
            let response = response.clone();
            async move {
                assert_eq!(request.method(), http::Method::PATCH);
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("a status patch body");
                let patch: serde_json::Value =
                    serde_json::from_slice(&body).expect("the patch is JSON");
                let status = &patch["status"];
                let conditions = status["conditions"]
                    .as_array()
                    .expect("the patch lists the conditions");
                let types = conditions
                    .iter()
                    .map(|condition| condition["type"].as_str().expect("a condition type"))
                    .collect::<Vec<_>>();
                assert_eq!(
                    types,
                    vec![
                        initial_parameters::CONDITION_TYPE,
                        credential_reload::CONDITION_TYPE
                    ]
                );
                assert_eq!(conditions[1]["status"], "False");
                assert_eq!(conditions[1]["reason"], "NotAdopted");
                assert_eq!(conditions[1]["observedGeneration"], 3);
                assert_eq!(status["credentialReloads"], json!([reload()]));
                Ok::<_, Infallible>(http::Response::new(Body::from(response)))
            }
        });
        let clusters = Api::namespaced(Client::new(service, "nervix"), "nervix");
        let renewals = CredentialsReport::of_node(
            "node-2",
            credential_reload::NodeState::NotAdopted,
            vec![reload()],
        );

        patch_status(
            &clusters,
            &cluster,
            3,
            Initialization {
                phase: Some(NervixClusterInitializationPhase::Initializing),
                committed_parameters: None,
                uncommitted_reason: None,
            },
            &renewals,
        )
        .await
        .expect("the status is patched");
    }

    #[test]
    fn a_resource_with_an_invalid_tag_reports_the_tag_and_preserves_other_conditions() {
        let mut cluster = cluster();
        cluster
            .spec
            .node_tags
            .insert("Pool".to_string(), "analytics".to_string());
        let error = NodeTagArguments::from_spec(&cluster.spec).expect_err("the key is invalid");
        let earlier = Time("2026-05-01T00:00:00Z".parse().unwrap());
        let later = Time("2026-05-02T00:00:00Z".parse().unwrap());
        let committed = Condition {
            type_: initial_parameters::CONDITION_TYPE.to_string(),
            status: "True".to_string(),
            reason: "Committed".to_string(),
            message: "The settings are committed.".to_string(),
            observed_generation: Some(1),
            last_transition_time: earlier.clone(),
        };
        let first = node_tag_refusal_conditions(
            std::slice::from_ref(&committed),
            Some(2),
            &error,
            earlier.clone(),
        );
        assert_eq!(first[0], committed);
        assert_eq!(first[1].type_, NODE_TAGS_CONDITION);
        assert_eq!(first[1].status, "False");
        assert_eq!(first[1].reason, "InvalidNodeTags");
        assert!(first[1].message.contains("spec.nodeTags tag \"Pool\""));
        assert_eq!(first[1].observed_generation, Some(2));
        let repeated = node_tag_refusal_conditions(&first, Some(3), &error, later);
        assert_eq!(repeated.len(), 2);
        assert_eq!(repeated[1].observed_generation, Some(3));
        assert_eq!(repeated[1].last_transition_time, earlier);
    }

    #[test]
    fn initialization_phase_starts_only_when_a_password_secret_is_configured() {
        let mut cluster = cluster();
        assert_eq!(initialization_phase(&cluster), None);
        assert_eq!(
            stateful_set_mode(initialization_phase(&cluster)),
            StatefulSetMode::Running
        );

        cluster.spec.initial_user_password_secret_ref = Some(SecretKeyRef {
            name: "nervix-initial-password".to_string(),
            key: "password".to_string(),
        });
        assert_eq!(
            initialization_phase(&cluster),
            Some(NervixClusterInitializationPhase::Initializing)
        );
        assert_eq!(
            stateful_set_mode(initialization_phase(&cluster)),
            StatefulSetMode::Initializing
        );
    }

    #[test]
    fn credential_removal_continues_if_the_secret_reference_is_removed() {
        let mut cluster = cluster();
        cluster.status = Some(NervixClusterStatus {
            initialization_phase: Some(NervixClusterInitializationPhase::RemovingCredentials),
            ..Default::default()
        });

        assert_eq!(
            initialization_phase(&cluster),
            Some(NervixClusterInitializationPhase::RemovingCredentials)
        );
        assert_eq!(
            stateful_set_mode(initialization_phase(&cluster)),
            StatefulSetMode::RemovingCredentials
        );
    }

    #[test]
    fn rollout_is_complete_only_after_the_new_ready_revision_is_observed() {
        let mut stateful_set = StatefulSet {
            metadata: ObjectMeta {
                generation: Some(4),
                ..Default::default()
            },
            status: Some(StatefulSetStatus {
                observed_generation: Some(4),
                replicas: 1,
                ready_replicas: Some(1),
                updated_replicas: Some(1),
                current_revision: Some("nervix-abc".to_string()),
                update_revision: Some("nervix-abc".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };

        assert!(stateful_set_rollout_complete(&stateful_set, 1));

        stateful_set.status.as_mut().unwrap().update_revision = Some("nervix-def".to_string());
        assert!(!stateful_set_rollout_complete(&stateful_set, 1));

        stateful_set.status.as_mut().unwrap().update_revision = Some("nervix-abc".to_string());
        stateful_set.status.as_mut().unwrap().observed_generation = Some(3);
        assert!(!stateful_set_rollout_complete(&stateful_set, 1));
    }

    fn cluster() -> NervixCluster {
        NervixCluster::new(
            "nervix",
            NervixClusterSpec {
                image: "ghcr.io/nervix-io/nervix:test".to_string(),
                replicas: 3,
                cluster_id: None,
                initial_user_password_secret_ref: None,
                initial_cluster_parameters: Default::default(),
                node_tags: Default::default(),
                nodes: Vec::new(),
                storage: "20Gi".to_string(),
                log_filter: None,
                fatal_shutdown_timeout_seconds: None,
                local_access: None,
                resources: Default::default(),
            },
        )
    }
}
