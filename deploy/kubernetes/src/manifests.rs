use std::collections::BTreeMap;

use k8s_openapi::api::apps::v1::{StatefulSet, StatefulSetSpec};
use k8s_openapi::api::core::v1::{
    Capabilities, Container, ContainerPort, EnvVar, EnvVarSource, PersistentVolumeClaim,
    PersistentVolumeClaimSpec, PodSecurityContext, PodSpec, PodTemplateSpec, Probe, SeccompProfile,
    SecretKeySelector, SecretVolumeSource, SecurityContext, Service, ServicePort, ServiceSpec,
    TCPSocketAction, Volume, VolumeMount, VolumeResourceRequirements,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta, OwnerReference};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use serde_json::Value;

use crate::cluster::{ClusterSpec, GROUP, KIND, RivetCluster, VERSION};

pub const CLUSTER_LABEL: &str = "rivet.hpcl.io/cluster";
pub const ROLE_LABEL: &str = "rivet.hpcl.io/role";

const MAX_CLUSTER_NAME_LENGTH: usize = 45;
const RESP_PORT: (&str, i32) = ("resp", 6379);
const NATIVE_PORT: (&str, i32) = ("native", 6380);
const NONROOT_ID: i64 = 65532;
const DATA_VOLUME: &str = "data";
const TLS_VOLUME: &str = "tls";
const TLS_SECRET_MODE: i32 = 0o440;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Primary,
    Replica,
}

impl Role {
    pub const ALL: [Role; 2] = [Role::Primary, Role::Replica];

    pub fn as_str(self) -> &'static str {
        match self {
            Role::Primary => "primary",
            Role::Replica => "replica",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("cluster name must be a DNS label of up to 45 characters")]
pub struct InvalidClusterName;

#[derive(Debug, Clone)]
pub enum Desired {
    Service(Box<Service>),
    StatefulSet(Box<StatefulSet>),
}

impl Desired {
    pub fn kind(&self) -> &'static str {
        match self {
            Desired::Service(_) => "Service",
            Desired::StatefulSet(_) => "StatefulSet",
        }
    }

    pub fn name(&self) -> &str {
        let metadata = match self {
            Desired::Service(service) => &service.metadata,
            Desired::StatefulSet(stateful_set) => &stateful_set.metadata,
        };
        metadata.name.as_deref().unwrap_or_default()
    }

    pub fn apply_body(&self) -> Result<Value, serde_json::Error> {
        match self {
            Desired::Service(service) => serde_json::to_value(service),
            Desired::StatefulSet(stateful_set) => {
                let mut body = serde_json::to_value(stateful_set)?;
                strip_claim_template_type_fields(&mut body);
                Ok(body)
            }
        }
    }
}

fn strip_claim_template_type_fields(body: &mut Value) {
    let templates = body
        .pointer_mut("/spec/volumeClaimTemplates")
        .and_then(Value::as_array_mut);
    for template in templates.into_iter().flatten() {
        if let Some(fields) = template.as_object_mut() {
            fields.remove("apiVersion");
            fields.remove("kind");
        }
    }
}

pub fn is_valid_cluster_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    let alphanumeric = |byte: &u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    bytes.len() <= MAX_CLUSTER_NAME_LENGTH
        && bytes.first().is_some_and(alphanumeric)
        && bytes.last().is_some_and(alphanumeric)
        && bytes.iter().all(|byte| alphanumeric(byte) || *byte == b'-')
}

pub fn desired_objects(cluster: &RivetCluster) -> Result<Vec<Desired>, InvalidClusterName> {
    let blueprint = Blueprint::new(cluster)?;
    Ok(Role::ALL
        .into_iter()
        .flat_map(|role| {
            [
                Desired::Service(Box::new(blueprint.service(role))),
                Desired::StatefulSet(Box::new(blueprint.stateful_set(role))),
            ]
        })
        .collect())
}

struct Blueprint<'a> {
    name: &'a str,
    namespace: &'a str,
    owner: OwnerReference,
    spec: &'a ClusterSpec,
}

impl<'a> Blueprint<'a> {
    fn new(cluster: &'a RivetCluster) -> Result<Self, InvalidClusterName> {
        let metadata = &cluster.metadata;
        let name = metadata.name.as_deref().unwrap_or_default();
        if !is_valid_cluster_name(name) {
            return Err(InvalidClusterName);
        }
        let owner = OwnerReference {
            api_version: format!("{GROUP}/{VERSION}"),
            kind: KIND.to_owned(),
            name: name.to_owned(),
            uid: metadata.uid.clone().unwrap_or_default(),
            controller: Some(true),
            block_owner_deletion: None,
        };
        Ok(Self {
            name,
            namespace: metadata.namespace.as_deref().unwrap_or_default(),
            owner,
            spec: &cluster.spec,
        })
    }

    fn object_name(&self, role: Role) -> String {
        format!("{}-{}", self.name, role.as_str())
    }

    fn labels(&self, role: Role) -> BTreeMap<String, String> {
        BTreeMap::from([
            (CLUSTER_LABEL.to_owned(), self.name.to_owned()),
            (ROLE_LABEL.to_owned(), role.as_str().to_owned()),
        ])
    }

    fn metadata(&self, role: Role) -> ObjectMeta {
        ObjectMeta {
            name: Some(self.object_name(role)),
            namespace: Some(self.namespace.to_owned()),
            owner_references: Some(vec![self.owner.clone()]),
            labels: Some(self.labels(role)),
            ..ObjectMeta::default()
        }
    }

    fn service(&self, role: Role) -> Service {
        let ports = [RESP_PORT, NATIVE_PORT]
            .into_iter()
            .map(|(name, port)| ServicePort {
                name: Some(name.to_owned()),
                port,
                target_port: Some(IntOrString::String(name.to_owned())),
                ..ServicePort::default()
            })
            .collect();
        Service {
            metadata: self.metadata(role),
            spec: Some(ServiceSpec {
                cluster_ip: Some("None".to_owned()),
                selector: Some(self.labels(role)),
                ports: Some(ports),
                ..ServiceSpec::default()
            }),
            status: None,
        }
    }

    fn stateful_set(&self, role: Role) -> StatefulSet {
        let replicas = match role {
            Role::Primary => 1,
            Role::Replica => self.spec.total_replicas() - 1,
        };
        StatefulSet {
            metadata: self.metadata(role),
            spec: StatefulSetSpec {
                replicas: Some(replicas),
                service_name: Some(self.object_name(role)),
                selector: LabelSelector {
                    match_labels: Some(self.labels(role)),
                    match_expressions: None,
                },
                template: PodTemplateSpec {
                    metadata: Some(ObjectMeta {
                        labels: Some(self.labels(role)),
                        ..ObjectMeta::default()
                    }),
                    spec: Some(self.pod(role)),
                },
                volume_claim_templates: Some(vec![self.claim_template()]),
                ..StatefulSetSpec::default()
            },
            status: None,
        }
    }

    fn pod(&self, role: Role) -> PodSpec {
        let volumes = self.spec.tls.as_ref().map(|tls| {
            vec![Volume {
                name: TLS_VOLUME.to_owned(),
                secret: Some(SecretVolumeSource {
                    secret_name: Some(tls.secret_name.clone()),
                    default_mode: Some(TLS_SECRET_MODE),
                    ..SecretVolumeSource::default()
                }),
                ..Volume::default()
            }]
        });
        PodSpec {
            automount_service_account_token: Some(false),
            termination_grace_period_seconds: Some(90),
            security_context: Some(PodSecurityContext {
                run_as_non_root: Some(true),
                run_as_user: Some(NONROOT_ID),
                run_as_group: Some(NONROOT_ID),
                fs_group: Some(NONROOT_ID),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".to_owned(),
                    localhost_profile: None,
                }),
                ..PodSecurityContext::default()
            }),
            containers: vec![self.container(role)],
            volumes,
            ..PodSpec::default()
        }
    }

    fn container(&self, role: Role) -> Container {
        let readiness = Probe {
            tcp_socket: Some(TCPSocketAction {
                port: IntOrString::String(RESP_PORT.0.to_owned()),
                host: None,
            }),
            period_seconds: Some(2),
            ..Probe::default()
        };
        let startup = Probe {
            failure_threshold: Some(150),
            ..readiness.clone()
        };
        let mut mounts = vec![VolumeMount {
            name: DATA_VOLUME.to_owned(),
            mount_path: "/data".to_owned(),
            ..VolumeMount::default()
        }];
        if self.spec.tls.is_some() {
            mounts.push(VolumeMount {
                name: TLS_VOLUME.to_owned(),
                mount_path: "/tls".to_owned(),
                read_only: Some(true),
                ..VolumeMount::default()
            });
        }
        let ports = [RESP_PORT, NATIVE_PORT]
            .into_iter()
            .map(|(name, port)| ContainerPort {
                name: Some(name.to_owned()),
                container_port: port,
                ..ContainerPort::default()
            })
            .collect();
        Container {
            name: "rivet".to_owned(),
            image: Some(self.spec.image.clone()),
            image_pull_policy: Some(
                self.spec
                    .image_pull_policy
                    .clone()
                    .unwrap_or_else(|| "IfNotPresent".to_owned()),
            ),
            env: Some(self.environment(role)),
            ports: Some(ports),
            readiness_probe: Some(readiness),
            startup_probe: Some(startup),
            security_context: Some(SecurityContext {
                allow_privilege_escalation: Some(false),
                read_only_root_filesystem: Some(true),
                capabilities: Some(Capabilities {
                    drop: Some(vec!["ALL".to_owned()]),
                    add: None,
                }),
                ..SecurityContext::default()
            }),
            volume_mounts: Some(mounts),
            ..Container::default()
        }
    }

    fn environment(&self, role: Role) -> Vec<EnvVar> {
        let mut values = BTreeMap::from([
            ("RIVET_REDIS_BIND", "0.0.0.0:6379".to_owned()),
            ("RIVET_NATIVE_BIND", "0.0.0.0:6380".to_owned()),
            ("RIVET_JOURNAL", "/data/changes.log".to_owned()),
            ("RIVET_SNAPSHOT", "/data/store.rvt".to_owned()),
            ("RIVET_FSYNC", "always".to_owned()),
        ]);
        if role == Role::Replica {
            values.insert(
                "RIVET_REPLICAOF",
                format!(
                    "{}.{}.svc:6379",
                    self.object_name(Role::Primary),
                    self.namespace
                ),
            );
        }
        if self.spec.tls.is_some() {
            let mutual = self.spec.mutual_tls();
            values.insert("RIVET_TLS_CERT", "/tls/tls.crt".to_owned());
            values.insert("RIVET_TLS_KEY", "/tls/tls.key".to_owned());
            if mutual {
                values.insert("RIVET_TLS_CLIENT_CA", "/tls/ca.crt".to_owned());
            }
            if role == Role::Replica {
                values.insert("RIVET_REPL_TLS_CA", "/tls/ca.crt".to_owned());
                if mutual {
                    values.insert("RIVET_REPL_TLS_CERT", "/tls/tls.crt".to_owned());
                    values.insert("RIVET_REPL_TLS_KEY", "/tls/tls.key".to_owned());
                }
            }
        }
        let password = EnvVar {
            name: "RIVET_PASSWORD".to_owned(),
            value: None,
            value_from: Some(EnvVarSource {
                secret_key_ref: Some(SecretKeySelector {
                    name: self.spec.credentials_secret.clone(),
                    key: "password".to_owned(),
                    optional: None,
                }),
                ..EnvVarSource::default()
            }),
        };
        std::iter::once(password)
            .chain(values.into_iter().map(|(name, value)| EnvVar {
                name: name.to_owned(),
                value: Some(value),
                value_from: None,
            }))
            .collect()
    }

    fn claim_template(&self) -> PersistentVolumeClaim {
        let size = self
            .spec
            .storage
            .clone()
            .unwrap_or_else(|| "1Gi".to_owned());
        PersistentVolumeClaim {
            metadata: ObjectMeta {
                name: Some(DATA_VOLUME.to_owned()),
                ..ObjectMeta::default()
            },
            spec: Some(PersistentVolumeClaimSpec {
                access_modes: Some(vec!["ReadWriteOnce".to_owned()]),
                resources: Some(VolumeResourceRequirements {
                    requests: Some(BTreeMap::from([("storage".to_owned(), Quantity(size))])),
                    limits: None,
                }),
                storage_class_name: self.spec.storage_class_name.clone(),
                ..PersistentVolumeClaimSpec::default()
            }),
            status: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use kube::Resource;
    use serde::Deserialize;

    use super::*;

    #[derive(Deserialize)]
    struct Case {
        cluster: Value,
        #[serde(default)]
        resources: Vec<Expected>,
        error: Option<String>,
    }

    #[derive(Deserialize)]
    struct Expected {
        collection: String,
        object: Value,
    }

    fn recorded_cases() -> Vec<Case> {
        serde_json::from_str(include_str!("fixtures/manifests.json")).unwrap()
    }

    fn collection(desired: &Desired, namespace: &str) -> String {
        match desired {
            Desired::Service(_) => Service::url_path(&(), Some(namespace)),
            Desired::StatefulSet(_) => StatefulSet::url_path(&(), Some(namespace)),
        }
    }

    fn cluster_of(case: &Case) -> RivetCluster {
        serde_json::from_value(case.cluster.clone()).unwrap()
    }

    #[test]
    fn builders_reproduce_the_recorded_manifests() {
        let cases = recorded_cases();
        assert!(cases.iter().filter(|case| case.error.is_none()).count() >= 5);
        for case in cases.iter().filter(|case| case.error.is_none()) {
            let cluster = cluster_of(case);
            let namespace = cluster.metadata.namespace.clone().unwrap();
            let produced = desired_objects(&cluster).unwrap();
            assert_eq!(produced.len(), case.resources.len());
            for (desired, expected) in produced.iter().zip(&case.resources) {
                assert_eq!(collection(desired, &namespace), expected.collection);
                assert_eq!(desired.apply_body().unwrap(), expected.object);
                assert_eq!(Some(desired.kind()), expected.object["kind"].as_str());
                assert_eq!(
                    Some(desired.name()),
                    expected.object["metadata"]["name"].as_str()
                );
            }
        }
    }

    #[test]
    fn recorded_invalid_names_are_rejected() {
        let cases = recorded_cases();
        let rejected: Vec<_> = cases.iter().filter(|case| case.error.is_some()).collect();
        assert!(rejected.len() >= 5);
        for case in rejected {
            let error = desired_objects(&cluster_of(case)).unwrap_err();
            assert_eq!(Some(error.to_string()), case.error);
        }
    }

    #[test]
    fn name_rule_matches_the_label_pattern() {
        for valid in ["a", "a1", "a-b", "0", "orders", &"x".repeat(45)] {
            assert!(is_valid_cluster_name(valid), "{valid}");
        }
        for invalid in ["", "-", "a-", "-a", "A", "a.b", "a_b", "é", &"x".repeat(46)] {
            assert!(!is_valid_cluster_name(invalid), "{invalid}");
        }
    }

    #[test]
    fn claim_template_type_fields_are_not_sent() {
        let cluster = cluster_of(&recorded_cases()[0]);
        let objects = desired_objects(&cluster).unwrap();
        let typed = match &objects[1] {
            Desired::StatefulSet(stateful_set) => serde_json::to_value(stateful_set).unwrap(),
            Desired::Service(_) => panic!("expected a StatefulSet"),
        };
        assert_eq!(
            typed["spec"]["volumeClaimTemplates"][0]["kind"],
            "PersistentVolumeClaim"
        );
        let body = objects[1].apply_body().unwrap();
        let template = &body["spec"]["volumeClaimTemplates"][0];
        assert!(template.get("kind").is_none() && template.get("apiVersion").is_none());
        assert_eq!(template["metadata"]["name"], DATA_VOLUME);
    }
}
