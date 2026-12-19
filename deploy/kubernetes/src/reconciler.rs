use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use k8s_openapi::api::apps::v1::StatefulSet;
use k8s_openapi::api::core::v1::Service;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::api::{Patch, PatchParams};
use kube::core::Status;
use kube::runtime::controller::{Action, Error as ControllerError};
use kube::runtime::reflector::ObjectRef;
use kube::runtime::{Controller, watcher};
use kube::{Api, Client, Resource, ResourceExt};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tracing::{debug, error, warn};

use crate::cluster::{ClusterStatus, GROUP, KIND, RivetCluster, VERSION};
use crate::manifests::{CLUSTER_LABEL, Desired, desired_objects};

pub const FIELD_MANAGER: &str = "rivet-operator";
pub const RETRY_INTERVAL: Duration = Duration::from_secs(2);
pub const RESYNC_INTERVAL: Duration = Duration::from_secs(300);
const APPLY_ATTEMPTS: u32 = 5;
const STATUS_MESSAGE_LIMIT: usize = 512;
const READY: &str = "Ready";
const PROGRESSING: &str = "Progressing";
const FAILED: &str = "Error";

pub struct Context {
    pub client: Client,
}

#[derive(Debug, thiserror::Error)]
pub enum ReconcileError {
    #[error("{0}")]
    Kubernetes(#[from] kube::Error),
    #[error("cannot encode {kind} {name}: {source}")]
    Encoding {
        kind: &'static str,
        name: String,
        source: serde_json::Error,
    },
}

enum Failure {
    Refused(String),
    Rejected(Box<Status>),
    Unreachable(ReconcileError),
}

impl From<kube::Error> for Failure {
    fn from(error: kube::Error) -> Self {
        match error {
            kube::Error::Api(status) => Failure::Rejected(status),
            other => Failure::Unreachable(other.into()),
        }
    }
}

pub async fn run(watch_client: Client, request_client: Client) {
    let namespace = watch_client.default_namespace().to_owned();
    let owned = watcher::Config::default().labels(CLUSTER_LABEL);
    Controller::new(
        Api::<RivetCluster>::namespaced(watch_client.clone(), &namespace),
        watcher::Config::default(),
    )
    .watches(
        Api::<Service>::namespaced(watch_client.clone(), &namespace),
        owned.clone(),
        related_clusters::<Service>,
    )
    .watches(
        Api::<StatefulSet>::namespaced(watch_client, &namespace),
        owned,
        related_clusters::<StatefulSet>,
    )
    .shutdown_on_signal()
    .run(
        reconcile,
        error_policy,
        Arc::new(Context {
            client: request_client,
        }),
    )
    .for_each(|outcome| async move { report(outcome) })
    .await;
}

fn related_clusters<K: Resource>(object: K) -> Vec<ObjectRef<RivetCluster>> {
    let namespace = object.namespace().unwrap_or_default();
    let api_version = format!("{GROUP}/{VERSION}");
    let owners = object
        .owner_references()
        .iter()
        .filter(|owner| {
            owner.controller == Some(true) && owner.kind == KIND && owner.api_version == api_version
        })
        .map(|owner| owner.name.clone());
    let labelled = object.labels().get(CLUSTER_LABEL).cloned();
    owners
        .chain(labelled)
        .map(|name| ObjectRef::new(&name).within(&namespace))
        .collect()
}

fn report(
    outcome: Result<
        (ObjectRef<RivetCluster>, Action),
        ControllerError<ReconcileError, watcher::Error>,
    >,
) {
    match outcome {
        Ok(_) => {}
        Err(ControllerError::ReconcilerFailed(failure, object)) => {
            error!("{}: {failure}", object.name);
        }
        Err(ControllerError::ObjectNotFound(object)) => {
            debug!("{} is no longer present", object.name);
        }
        Err(ControllerError::QueueError(failure)) => error!("Kubernetes API: {failure}"),
        Err(failure) => error!("{failure}"),
    }
}

pub fn error_policy(_: Arc<RivetCluster>, _: &ReconcileError, _: Arc<Context>) -> Action {
    Action::requeue(RETRY_INTERVAL)
}

pub async fn reconcile(
    cluster: Arc<RivetCluster>,
    context: Arc<Context>,
) -> Result<Action, ReconcileError> {
    if cluster.metadata.deletion_timestamp.is_some() {
        return Ok(Action::await_change());
    }
    let name = cluster.name_any();
    let namespace = cluster.namespace().unwrap_or_default();
    let generation = cluster.metadata.generation.unwrap_or_default();
    let mut ready = 0;
    let status = match apply_desired(&context.client, &cluster, &namespace, &mut ready).await {
        Ok(()) => settled_status(generation, ready, cluster.spec.total_replicas()),
        Err(Failure::Refused(message)) => failed_status(generation, ready, &message),
        Err(Failure::Rejected(status)) => {
            warn!("{name}: {}", status.message);
            failed_status(generation, ready, &http_error_text(&status))
        }
        Err(Failure::Unreachable(failure)) => return Err(failure),
    };
    if cluster.status.as_ref() != Some(&status) {
        let clusters = Api::<RivetCluster>::namespaced(context.client.clone(), &namespace);
        let parameters = PatchParams {
            field_manager: Some(FIELD_MANAGER.to_owned()),
            ..PatchParams::default()
        };
        let patch = Patch::Merge(status_patch(&cluster, &status));
        match clusters.patch_status(&name, &parameters, &patch).await {
            Err(kube::Error::Api(rejection)) if rejection.code == 409 => {
                debug!("{name}: status was computed from an outdated version");
                return Ok(Action::requeue(RETRY_INTERVAL));
            }
            outcome => {
                outcome?;
            }
        }
    }
    Ok(match status.phase.as_deref() {
        Some(FAILED) => Action::requeue(RETRY_INTERVAL),
        _ => Action::requeue(RESYNC_INTERVAL),
    })
}

async fn apply_desired(
    client: &Client,
    cluster: &RivetCluster,
    namespace: &str,
    ready: &mut i64,
) -> Result<(), Failure> {
    let objects =
        desired_objects(cluster).map_err(|invalid| Failure::Refused(invalid.to_string()))?;
    let owner_uid = cluster.metadata.uid.as_deref().unwrap_or_default();
    let services = Api::<Service>::namespaced(client.clone(), namespace);
    let stateful_sets = Api::<StatefulSet>::namespaced(client.clone(), namespace);
    for desired in &objects {
        let body = desired.apply_body().map_err(|source| {
            Failure::Unreachable(ReconcileError::Encoding {
                kind: desired.kind(),
                name: desired.name().to_owned(),
                source,
            })
        })?;
        match desired {
            Desired::Service(_) => {
                ensure(&services, desired, body, owner_uid).await?;
            }
            Desired::StatefulSet(_) => {
                let observed = ensure(&stateful_sets, desired, body, owner_uid).await?;
                *ready += ready_replicas(&observed);
            }
        }
    }
    Ok(())
}

async fn ensure<K>(
    api: &Api<K>,
    desired: &Desired,
    body: Value,
    owner_uid: &str,
) -> Result<K, Failure>
where
    K: Resource<DynamicType = ()> + Clone + DeserializeOwned + Debug,
{
    let name = desired.name();
    let parameters = PatchParams::apply(FIELD_MANAGER).force();
    let mut attempt = 1;
    loop {
        let mut body = body.clone();
        if let Some(existing) = fetch(api, name).await? {
            if !is_controlled_by(existing.meta(), owner_uid) {
                return Err(Failure::Refused(format!(
                    "{} {name} belongs to a different owner",
                    desired.kind()
                )));
            }
            body["metadata"]["resourceVersion"] =
                Value::from(existing.meta().resource_version.clone());
        }
        match api.patch(name, &parameters, &Patch::Apply(&body)).await {
            Err(kube::Error::Api(status)) if status.code == 409 && attempt < APPLY_ATTEMPTS => {
                attempt += 1;
            }
            outcome => return outcome.map_err(Failure::from),
        }
    }
}

async fn fetch<K>(api: &Api<K>, name: &str) -> Result<Option<K>, kube::Error>
where
    K: Resource + Clone + DeserializeOwned + Debug,
{
    match api.get(name).await {
        Ok(object) => Ok(Some(object)),
        Err(kube::Error::Api(status)) if status.code == 404 => Ok(None),
        Err(failure) => Err(failure),
    }
}

pub fn is_controlled_by(metadata: &ObjectMeta, owner_uid: &str) -> bool {
    metadata
        .owner_references
        .iter()
        .flatten()
        .any(|owner| owner.controller == Some(true) && owner.uid == owner_uid)
}

pub fn ready_replicas(observed: &StatefulSet) -> i64 {
    match &observed.status {
        Some(status) if status.observed_generation == observed.metadata.generation => i64::from(
            status
                .ready_replicas
                .unwrap_or(0)
                .min(status.updated_replicas.unwrap_or(0)),
        ),
        _ => 0,
    }
}

pub fn settled_status(generation: i64, ready: i64, total: i32) -> ClusterStatus {
    let phase = if ready == i64::from(total) {
        READY
    } else {
        PROGRESSING
    };
    ClusterStatus {
        observed_generation: Some(generation),
        ready_replicas: Some(ready),
        phase: Some(phase.to_owned()),
        message: None,
    }
}

pub fn failed_status(generation: i64, ready: i64, message: &str) -> ClusterStatus {
    ClusterStatus {
        observed_generation: Some(generation),
        ready_replicas: Some(ready),
        phase: Some(FAILED.to_owned()),
        message: Some(message.chars().take(STATUS_MESSAGE_LIMIT).collect()),
    }
}

pub fn http_error_text(status: &Status) -> String {
    let reason = http::StatusCode::from_u16(status.code)
        .ok()
        .and_then(|code| code.canonical_reason())
        .unwrap_or_default();
    format!("HTTP Error {}: {reason}", status.code)
}

pub fn status_patch(cluster: &RivetCluster, status: &ClusterStatus) -> Value {
    json!({
        "metadata": {"resourceVersion": cluster.metadata.resource_version},
        "status": {
            "observedGeneration": status.observed_generation,
            "readyReplicas": status.ready_replicas,
            "phase": status.phase,
            "message": status.message,
        },
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use http::{Request, Response};
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::{OwnerReference, Time};
    use kube::client::Body;
    use serde::Deserialize;
    use tokio::task::JoinHandle;
    use tokio::time::timeout;
    use tower_test::mock::{self, Handle, SendResponse};

    use super::*;

    type ApiHandle = Handle<Request<Body>, Response<Body>>;
    type Responder = SendResponse<Response<Body>>;

    const PATIENCE: Duration = Duration::from_secs(10);

    #[derive(Deserialize)]
    struct Scenario {
        name: String,
        cluster: Value,
        phase: String,
        exchanges: Vec<Exchange>,
    }

    #[derive(Deserialize)]
    struct Exchange {
        method: String,
        path: String,
        query: BTreeMap<String, String>,
        content_type: Option<String>,
        body: Option<Value>,
        response_status: u16,
        response_body: Value,
    }

    struct Received {
        method: String,
        path: String,
        query: BTreeMap<String, String>,
        content_type: Option<String>,
        body: Option<Value>,
        responder: Responder,
    }

    fn recorded_scenarios() -> Vec<Scenario> {
        serde_json::from_str(include_str!("fixtures/reconcile.json")).unwrap()
    }

    fn scenario_cluster(name: &str) -> RivetCluster {
        let scenario = recorded_scenarios()
            .into_iter()
            .find(|scenario| scenario.name == name)
            .unwrap();
        serde_json::from_value(scenario.cluster).unwrap()
    }

    fn start(cluster: RivetCluster) -> (JoinHandle<Result<Action, ReconcileError>>, ApiHandle) {
        let (service, handle) = mock::pair::<Request<Body>, Response<Body>>();
        let client = Client::new(service, "shop");
        let task = tokio::spawn(reconcile(Arc::new(cluster), Arc::new(Context { client })));
        (task, handle)
    }

    async fn finish(
        task: JoinHandle<Result<Action, ReconcileError>>,
    ) -> Result<Action, ReconcileError> {
        timeout(PATIENCE, task)
            .await
            .expect("reconcile kept waiting")
            .unwrap()
    }

    async fn receive(handle: &mut ApiHandle) -> Received {
        let (request, responder) = timeout(PATIENCE, handle.next_request())
            .await
            .expect("no request arrived")
            .expect("client dropped");
        let query = request
            .uri()
            .query()
            .unwrap_or_default()
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                (key.to_owned(), value.to_owned())
            })
            .collect();
        let method = request.method().to_string();
        let path = request.uri().path().to_owned();
        let content_type = request
            .headers()
            .get(http::header::CONTENT_TYPE)
            .map(|value| value.to_str().unwrap().to_owned());
        let bytes = request.into_body().collect_bytes().await.unwrap();
        let body = (!bytes.is_empty()).then(|| serde_json::from_slice(&bytes).unwrap());
        Received {
            method,
            path,
            query,
            content_type,
            body,
            responder,
        }
    }

    fn reply(responder: Responder, status: u16, body: &Value) {
        let response = Response::builder()
            .status(status)
            .body(Body::from(serde_json::to_vec(body).unwrap()))
            .unwrap();
        responder.send_response(response);
    }

    fn api_failure(code: u16, reason: &str) -> Value {
        json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure",
               "message": "fixture", "reason": reason, "code": code})
    }

    fn live(mut body: Value, version: u64, status: Option<Value>) -> Value {
        body["metadata"]["resourceVersion"] = json!(version.to_string());
        body["metadata"]["generation"] = json!(2);
        if let Some(status) = status {
            body["status"] = status;
        }
        body
    }

    fn apply_query() -> BTreeMap<String, String> {
        BTreeMap::from([
            ("fieldManager".to_owned(), FIELD_MANAGER.to_owned()),
            ("force".to_owned(), "true".to_owned()),
        ])
    }

    fn status_query() -> BTreeMap<String, String> {
        BTreeMap::from([("fieldManager".to_owned(), FIELD_MANAGER.to_owned())])
    }

    #[tokio::test]
    async fn reconcile_replays_the_python_conversations() {
        let scenarios = recorded_scenarios();
        assert!(scenarios.len() >= 10);
        for scenario in scenarios {
            let name = &scenario.name;
            let (task, mut handle) = start(serde_json::from_value(scenario.cluster).unwrap());
            for exchange in &scenario.exchanges {
                let received = receive(&mut handle).await;
                assert_eq!(received.method, exchange.method, "{name}");
                assert_eq!(received.path, exchange.path, "{name}");
                let mut expected_query = exchange.query.clone();
                if exchange.path.ends_with("/status") {
                    assert!(expected_query.is_empty(), "{name}");
                    expected_query = status_query();
                }
                assert_eq!(received.query, expected_query, "{name} {}", exchange.path);
                if exchange.method != "GET" {
                    assert_eq!(received.content_type, exchange.content_type, "{name}");
                }
                assert_eq!(received.body, exchange.body, "{name} {}", exchange.path);
                reply(
                    received.responder,
                    exchange.response_status,
                    &exchange.response_body,
                );
            }
            let action = finish(task).await.unwrap();
            let interval = if scenario.phase == FAILED {
                RETRY_INTERVAL
            } else {
                RESYNC_INTERVAL
            };
            assert_eq!(action, Action::requeue(interval), "{name}");
        }
    }

    #[tokio::test]
    async fn missing_objects_are_created_by_server_side_apply() {
        let cluster = scenario_cluster("all ready");
        let desired = desired_objects(&cluster).unwrap();
        let (task, mut handle) = start(cluster);
        for (index, object) in desired.iter().enumerate() {
            let read = receive(&mut handle).await;
            assert_eq!(read.method, "GET");
            assert!(read.path.ends_with(&format!("/{}", object.name())));
            reply(read.responder, 404, &api_failure(404, "NotFound"));
            let apply = receive(&mut handle).await;
            assert_eq!(apply.method, "PATCH");
            assert_eq!(apply.query, apply_query());
            assert_eq!(
                apply.content_type.as_deref(),
                Some("application/apply-patch+yaml")
            );
            let body = object.apply_body().unwrap();
            assert!(body["metadata"].get("resourceVersion").is_none());
            assert_eq!(apply.body.as_ref(), Some(&body));
            let status = matches!(object, Desired::StatefulSet(_)).then(|| {
                json!({"replicas": 1, "readyReplicas": 1, "updatedReplicas": 1, "observedGeneration": 2})
            });
            reply(apply.responder, 201, &live(body, 20 + index as u64, status));
        }
        let patch = receive(&mut handle).await;
        assert!(patch.path.ends_with("/rivetclusters/orders/status"));
        assert_eq!(patch.query, status_query());
        assert_eq!(
            patch.content_type.as_deref(),
            Some("application/merge-patch+json")
        );
        let expected = json!({
            "metadata": {"resourceVersion": "500"},
            "status": {"observedGeneration": 3, "readyReplicas": 2, "phase": READY, "message": null},
        });
        assert_eq!(patch.body.as_ref(), Some(&expected));
        reply(
            patch.responder,
            200,
            &serde_json::to_value(scenario_cluster("all ready")).unwrap(),
        );
        assert_eq!(
            finish(task).await.unwrap(),
            Action::requeue(RESYNC_INTERVAL)
        );
    }

    async fn conflicting_primary_service(
        attempts_failing: u32,
    ) -> (Vec<Option<Value>>, Option<Value>) {
        let cluster = scenario_cluster("all ready");
        let service = desired_objects(&cluster).unwrap()[0].apply_body().unwrap();
        let (task, mut handle) = start(cluster);
        let mut applied_versions = Vec::new();
        for attempt in 0..APPLY_ATTEMPTS {
            let read = receive(&mut handle).await;
            assert_eq!(read.method, "GET");
            reply(
                read.responder,
                200,
                &live(service.clone(), 30 + u64::from(attempt), None),
            );
            let apply = receive(&mut handle).await;
            assert_eq!(apply.method, "PATCH");
            applied_versions.push(
                apply.body.unwrap()["metadata"]
                    .get("resourceVersion")
                    .cloned(),
            );
            if attempt < attempts_failing {
                reply(apply.responder, 409, &api_failure(409, "Conflict"));
            } else {
                reply(apply.responder, 200, &live(service.clone(), 99, None));
                let read = receive(&mut handle).await;
                assert!(read.path.ends_with("/statefulsets/orders-primary"));
                reply(read.responder, 403, &api_failure(403, "Forbidden"));
                break;
            }
        }
        let patch = receive(&mut handle).await;
        assert!(patch.path.ends_with("/status"));
        let message = patch
            .body
            .as_ref()
            .map(|body| body["status"]["message"].clone());
        reply(
            patch.responder,
            200,
            &serde_json::to_value(scenario_cluster("all ready")).unwrap(),
        );
        assert_eq!(finish(task).await.unwrap(), Action::requeue(RETRY_INTERVAL));
        (applied_versions, message)
    }

    #[tokio::test]
    async fn stale_resource_versions_are_read_again_before_reapplying() {
        let (versions, message) = conflicting_primary_service(2).await;
        assert_eq!(
            versions,
            vec![Some(json!("30")), Some(json!("31")), Some(json!("32"))]
        );
        assert_eq!(message, Some(json!("HTTP Error 403: Forbidden")));
    }

    #[tokio::test]
    async fn persistent_conflicts_are_reported_like_python() {
        let (versions, message) = conflicting_primary_service(APPLY_ATTEMPTS).await;
        assert_eq!(versions.len(), APPLY_ATTEMPTS as usize);
        assert_eq!(message, Some(json!("HTTP Error 409: Conflict")));
    }

    #[tokio::test]
    async fn outdated_status_writes_wait_for_the_newer_version() {
        let scenario = recorded_scenarios()
            .into_iter()
            .find(|scenario| scenario.name == "foreign controller")
            .unwrap();
        let (task, mut handle) = start(serde_json::from_value(scenario.cluster).unwrap());
        let read = receive(&mut handle).await;
        let first = &scenario.exchanges[0];
        reply(read.responder, first.response_status, &first.response_body);
        let patch = receive(&mut handle).await;
        assert!(patch.path.ends_with("/rivetclusters/orders/status"));
        reply(patch.responder, 409, &api_failure(409, "Conflict"));
        assert_eq!(finish(task).await.unwrap(), Action::requeue(RETRY_INTERVAL));
    }

    #[tokio::test]
    async fn transport_failures_leave_the_status_alone() {
        let (task, mut handle) = start(scenario_cluster("all ready"));
        let read = receive(&mut handle).await;
        read.responder
            .send_error(std::io::Error::other("connection reset"));
        assert!(matches!(
            finish(task).await,
            Err(ReconcileError::Kubernetes(_))
        ));
    }

    #[tokio::test]
    async fn clusters_being_deleted_are_skipped() {
        let mut cluster = scenario_cluster("all ready");
        cluster.metadata.deletion_timestamp = Some(Time(Default::default()));
        let (task, _handle) = start(cluster);
        assert_eq!(finish(task).await.unwrap(), Action::await_change());
    }

    #[test]
    fn owned_object_events_map_to_their_cluster() {
        let owner = |kind: &str, name: &str, controller: bool| OwnerReference {
            api_version: format!("{GROUP}/{VERSION}"),
            kind: kind.to_owned(),
            name: name.to_owned(),
            uid: "uid".to_owned(),
            controller: Some(controller),
            block_owner_deletion: None,
        };
        let service = |owners: Vec<OwnerReference>, label: Option<&str>| Service {
            metadata: ObjectMeta {
                name: Some("orders-primary".to_owned()),
                namespace: Some("shop".to_owned()),
                owner_references: Some(owners),
                labels: label
                    .map(|value| BTreeMap::from([(CLUSTER_LABEL.to_owned(), value.to_owned())])),
                ..ObjectMeta::default()
            },
            ..Service::default()
        };
        let names = |service: Service| -> Vec<(String, Option<String>)> {
            related_clusters(service)
                .into_iter()
                .map(|reference| (reference.name, reference.namespace))
                .collect()
        };
        let orders = ("orders".to_owned(), Some("shop".to_owned()));
        assert_eq!(
            names(service(vec![owner(KIND, "orders", true)], None)),
            vec![orders.clone()]
        );
        assert_eq!(names(service(vec![], Some("orders"))), vec![orders.clone()]);
        assert_eq!(
            names(service(vec![owner(KIND, "orders", false)], None)),
            vec![]
        );
        assert_eq!(
            names(service(vec![owner("Deployment", "orders", true)], None)),
            vec![]
        );
        let ledger = ("ledger".to_owned(), Some("shop".to_owned()));
        assert_eq!(
            names(service(vec![owner(KIND, "orders", true)], Some("ledger"))),
            vec![orders, ledger]
        );
    }

    #[test]
    fn error_messages_follow_python() {
        let status = failed_status(4, 1, &"x".repeat(600));
        assert_eq!(
            status.message.as_deref().map(str::len),
            Some(STATUS_MESSAGE_LIMIT)
        );
        assert_eq!(status.phase.as_deref(), Some(FAILED));
        let rejected = Status::failure("invalid", "Invalid").with_code(422);
        assert_eq!(
            http_error_text(&rejected),
            "HTTP Error 422: Unprocessable Entity"
        );
        assert_eq!(settled_status(1, 2, 2).phase.as_deref(), Some(READY));
        assert_eq!(settled_status(1, 1, 2).phase.as_deref(), Some(PROGRESSING));
    }
}
