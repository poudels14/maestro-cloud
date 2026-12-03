use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::ids::{DeploymentId, NodeId, ReplicaId, ServiceId};
use crate::resources::{EffectiveResources, OomPriority};
use crate::routing::affinity_token;
use crate::service::{Command, EgressRule, SecretsSpec, ServiceSpec, VolumeMount};

const RETAINED_RELEASES: usize = 3;
const TEMPLATE_OPEN: &str = "${{";
const TEMPLATE_CLOSE: &str = "}}";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum DeploymentStatus {
    Queued,
    Building,
    Deploying,
    Ready,
    Draining,
    Stopped,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Deployment {
    pub id: DeploymentId,
    pub service_id: ServiceId,
    pub spec: ServiceSpec,
    pub status: DeploymentStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_commit: Option<GitCommit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub built_on: Option<NodeId>,
    /// Numbered per service in creation order by the state machine; a restart runs the same code
    /// as the deployment it restarts and keeps its version. Deployments created before versions
    /// existed get theirs on the service's next deploy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_of: Option<DeploymentId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitCommit {
    pub reference: String,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Assignment {
    pub replica_id: ReplicaId,
    pub service_id: ServiceId,
    pub deployment_id: DeploymentId,
    pub node_id: NodeId,
    pub index: u32,
    pub image: String,
    pub resources: EffectiveResources,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retiring_since_ms: Option<u64>,
}

impl Assignment {
    pub fn is_retiring(&self) -> bool {
        self.retiring_since_ms.is_some()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplicaPlan {
    pub replica_id: ReplicaId,
    pub service_id: ServiceId,
    pub deployment_id: DeploymentId,
    pub image: String,
    pub resources: EffectiveResources,
    pub oom_priority: OomPriority,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<Command>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthcheck: Option<HealthcheckPlan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_restarts: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<VolumeMount>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secrets: Option<SecretsSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_source: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub egress: Vec<EgressRule>,
    /// Set while the replica's deployment drains and the service has `deploy.drain.checkPath`:
    /// the agent POSTs to it and reports the replica drained once it answers 202.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_check: Option<HealthcheckPlan>,
    /// Set while the replica's deployment drains with `deploy.drain.timeout`: when the drain ends.
    /// A replica stopped before then gets until then to exit after SIGTERM.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drain_deadline_ms: Option<u64>,
    /// `deploy.stopGracePeriod`: how long the replica gets to exit after SIGTERM.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_grace_secs: Option<u64>,
    /// The service serves no traffic, so a partitioned node stops it before it is rescheduled.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub worker: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HealthcheckPlan {
    pub path: String,
    pub port: u16,
    pub interval_secs: u32,
}

impl ReplicaPlan {
    pub fn new(assignment: &Assignment, spec: &ServiceSpec) -> Self {
        let deploy = &spec.deploy;
        let port = spec
            .ingress
            .as_ref()
            .map(|ingress| ingress.port)
            .or_else(|| deploy.expose_ports.first().copied());
        let healthcheck = deploy
            .healthcheck_path
            .clone()
            .zip(port)
            .map(|(path, port)| HealthcheckPlan {
                path,
                port,
                interval_secs: deploy.healthcheck_interval,
            });
        let variables = spec.ingress_variables();
        Self {
            replica_id: assignment.replica_id.clone(),
            service_id: assignment.service_id.clone(),
            deployment_id: assignment.deployment_id.clone(),
            image: assignment.image.clone(),
            resources: assignment.resources,
            oom_priority: deploy.oom_priority,
            command: deploy.command.clone(),
            env: replica_env(assignment, &variables, &deploy.env.items),
            healthcheck,
            max_restarts: deploy.max_restarts,
            stop_grace_secs: deploy.stop_grace_secs(),
            volumes: deploy.volumes.clone(),
            secrets: deploy
                .secrets
                .clone()
                .filter(|secrets| !secrets.items.is_empty())
                .map(|secrets| SecretsSpec {
                    source: None,
                    items: expand_all(&secrets.items, &variables),
                    comments: BTreeMap::new(),
                    ..secrets
                }),
            image_source: None,
            egress: deploy.egress.allow.clone(),
            drain_check: None,
            drain_deadline_ms: None,
            worker: spec.is_worker(),
        }
    }
}

fn replica_env(
    assignment: &Assignment,
    variables: &BTreeMap<String, String>,
    items: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::from([
        (
            "MAESTRO_NODE_ID".to_string(),
            assignment.node_id.to_string(),
        ),
        (
            "MAESTRO_REPLICA_INDEX".to_string(),
            assignment.index.to_string(),
        ),
        (
            "MAESTRO_REPLICA_ID".to_string(),
            assignment.replica_id.to_string(),
        ),
        (
            "MAESTRO_AFFINITY_TOKEN".to_string(),
            affinity_token(&assignment.replica_id),
        ),
    ]);
    env.extend(variables.clone());
    env.extend(expand_all(items, variables));
    env
}

fn expand_all(
    items: &BTreeMap<String, String>,
    variables: &BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    items
        .iter()
        .map(|(key, value)| (key.clone(), expand_templates(value, variables)))
        .collect()
}

fn expand_templates(value: &str, variables: &BTreeMap<String, String>) -> String {
    let mut expanded = String::with_capacity(value.len());
    let mut remaining = value;
    while let Some(open) = remaining.find(TEMPLATE_OPEN) {
        let after = &remaining[open + TEMPLATE_OPEN.len()..];
        let replacement = after.find(TEMPLATE_CLOSE).and_then(|close| {
            variables
                .get(after[..close].trim())
                .map(|value| (value, close + TEMPLATE_CLOSE.len()))
        });
        match replacement {
            Some((value, consumed)) => {
                expanded.push_str(&remaining[..open]);
                expanded.push_str(value);
                remaining = &after[consumed..];
            }
            None => {
                expanded.push_str(&remaining[..open + TEMPLATE_OPEN.len()]);
                remaining = after;
            }
        }
    }
    expanded.push_str(remaining);
    expanded
}

impl DeploymentStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Stopped | Self::Failed | Self::Cancelled)
    }
}

pub fn version_label(version: u64) -> String {
    format!("{version:08}")
}

/// The newest deployments of one service that went live with an image. Their images are kept so
/// any of them can be restarted without a rebuild.
pub fn retained_releases(deployments: &[Deployment]) -> Vec<&Deployment> {
    let mut released = deployments
        .iter()
        .filter(|deployment| deployment.image.is_some())
        .filter(|deployment| {
            matches!(
                deployment.status,
                DeploymentStatus::Ready | DeploymentStatus::Draining | DeploymentStatus::Stopped
            )
        })
        .collect::<Vec<_>>();
    released.sort_by_key(|deployment| std::cmp::Reverse(deployment.created_at_ms));
    released.truncate(RETAINED_RELEASES);
    released
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retains_the_newest_releases_that_went_live_with_an_image() {
        let deployment = |id: &str, at: u64, status: DeploymentStatus, image: bool| Deployment {
            id: DeploymentId::from(id),
            service_id: ServiceId::from("api"),
            spec: serde_json::from_value(serde_json::json!({ "name": "api", "image": "nginx" }))
                .unwrap(),
            status,
            image: image.then(|| format!("maestro.local/api:{id}")),
            failure: None,
            created_at_ms: at,
            updated_at_ms: at,
            git_commit: None,
            built_on: None,
            version: None,
            restart_of: None,
        };
        let deployments = vec![
            deployment("d1", 1, DeploymentStatus::Stopped, true),
            deployment("d2", 2, DeploymentStatus::Stopped, true),
            deployment("d3", 3, DeploymentStatus::Failed, true),
            deployment("d4", 4, DeploymentStatus::Stopped, true),
            deployment("d5", 5, DeploymentStatus::Ready, true),
            deployment("d6", 6, DeploymentStatus::Building, false),
        ];
        let retained = retained_releases(&deployments)
            .iter()
            .map(|deployment| deployment.id.to_string())
            .collect::<Vec<_>>();
        assert_eq!(retained, ["d5", "d4", "d2"]);
    }

    #[test]
    fn fills_in_known_placeholders_and_leaves_the_rest() {
        let variables = BTreeMap::from([
            (
                "MAESTRO_INGRESS_HOST".to_string(),
                "pr-12.preview.example".to_string(),
            ),
            ("MAESTRO_INGRESS_PORT".to_string(), "8080".to_string()),
        ]);
        assert_eq!(
            expand_templates(
                "https://${{ MAESTRO_INGRESS_HOST }}:${{MAESTRO_INGRESS_PORT}}/",
                &variables
            ),
            "https://pr-12.preview.example:8080/"
        );
        assert_eq!(
            expand_templates("${{ UNKNOWN }} and ${{ MAESTRO_INGRESS_HOST", &variables),
            "${{ UNKNOWN }} and ${{ MAESTRO_INGRESS_HOST"
        );
        assert_eq!(
            expand_templates("plain ${HOME}", &variables),
            "plain ${HOME}"
        );
    }
}
