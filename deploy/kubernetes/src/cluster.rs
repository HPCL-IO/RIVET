use kube::CustomResource;
use serde::{Deserialize, Serialize};

pub const GROUP: &str = "rivet.hpcl.io";
pub const VERSION: &str = "v1alpha1";
pub const KIND: &str = "RivetCluster";

#[derive(CustomResource, Clone, Debug, Default, Deserialize, Serialize)]
#[kube(
    group = "rivet.hpcl.io",
    version = "v1alpha1",
    kind = "RivetCluster",
    plural = "rivetclusters",
    shortname = "rvt",
    namespaced,
    status = "ClusterStatus",
    schema = "disabled"
)]
#[serde(rename_all = "camelCase")]
pub struct ClusterSpec {
    pub image: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_pull_policy: Option<String>,
    pub credentials_secret: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replicas: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_class_name: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TlsSpec {
    pub secret_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_client_certificate: Option<bool>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ClusterStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_replicas: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl ClusterSpec {
    pub fn total_replicas(&self) -> i32 {
        self.replicas.unwrap_or(1)
    }

    pub fn mutual_tls(&self) -> bool {
        self.tls
            .as_ref()
            .and_then(|tls| tls.require_client_certificate)
            .unwrap_or(false)
    }
}

#[cfg(test)]
mod tests {
    use kube::Resource;

    use super::*;

    #[test]
    fn resource_identity_matches_the_definition() {
        assert_eq!(RivetCluster::group(&()), GROUP);
        assert_eq!(RivetCluster::version(&()), VERSION);
        assert_eq!(RivetCluster::kind(&()), KIND);
        assert_eq!(
            RivetCluster::url_path(&(), Some("shop")),
            "/apis/rivet.hpcl.io/v1alpha1/namespaces/shop/rivetclusters"
        );
    }

    #[test]
    fn definition_file_declares_the_same_names() {
        let definition = include_str!("../crd.yaml");
        for expected in [
            "name: rivetclusters.rivet.hpcl.io",
            "group: rivet.hpcl.io",
            "plural: rivetclusters",
            "kind: RivetCluster",
            "shortNames: [rvt]",
            "- name: v1alpha1",
        ] {
            assert!(definition.contains(expected), "{expected}");
        }
    }
}
