use std::time::Duration;

use maestro_core::ReplicaPlan;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::error::AgentError;
use crate::source::PlanSource;

const CHECK_INTERVAL: Duration = Duration::from_secs(5);
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// A node that only lost the control plane, while its peers are still reachable, keeps serving
/// through leader changes and control-plane outages for this long.
const DETACHED_GRACE: Duration = Duration::from_secs(5 * 60);
/// A detached node that cannot reach any peer either is partitioned off. It stops taking traffic
/// before the control plane, which expires it about 45 seconds in, reschedules its replicas.
const ISOLATED_INGRESS_GRACE: Duration = Duration::from_secs(20);
/// An isolated node stops its workers this long into a detachment, ahead of the control plane
/// rescheduling them after 10 minutes, so a worker never runs on both sides of a partition.
const ISOLATED_WORKER_GRACE: Duration = Duration::from_secs(9 * 60);

/// What a node stops doing while it is cut off from the control plane.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Fencing {
    pub ingress: bool,
    pub workers: bool,
}

pub struct Fence {
    attached: watch::Receiver<bool>,
    peers: watch::Receiver<Vec<String>>,
    fencing: watch::Sender<Fencing>,
}

impl Fence {
    pub fn new(attached: watch::Receiver<bool>, peers: watch::Receiver<Vec<String>>) -> Self {
        Self {
            attached,
            peers,
            fencing: watch::channel(fencing(Fencing::default(), None, false)).0,
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<Fencing> {
        self.fencing.subscribe()
    }

    pub async fn run(self) {
        let mut ticker = tokio::time::interval(CHECK_INTERVAL);
        let mut last_attached = None;
        loop {
            ticker.tick().await;
            if *self.attached.borrow() {
                last_attached = Some(Instant::now());
            }
            let detached_for = last_attached.map(|attached_at: Instant| attached_at.elapsed());
            let isolated = match detached_for {
                Some(detached_for) if detached_for >= ISOLATED_INGRESS_GRACE => {
                    self.isolated().await
                }
                _ => false,
            };
            let previous = *self.fencing.borrow();
            let next = fencing(previous, detached_for, isolated);
            self.fencing.send_if_modified(|current| {
                let changed = *current != next;
                if changed {
                    tracing::warn!(?detached_for, isolated, ?next, "node fencing changed");
                    *current = next;
                }
                changed
            });
        }
    }

    /// Detached and unable to reach any peer; a node without known peers is never isolated,
    /// since it cannot tell a partition from a control-plane outage.
    async fn isolated(&self) -> bool {
        let peers = self.peers.borrow().clone();
        let probes = peers.iter().cloned().map(reachable).collect::<JoinSet<_>>();
        !peers.is_empty() && !probes.join_all().await.contains(&true)
    }
}

/// Plans with workers left out while the node has them fenced.
pub struct FencedPlans<S: PlanSource> {
    source: S,
    fencing: Mutex<watch::Receiver<Fencing>>,
}

impl<S: PlanSource> FencedPlans<S> {
    pub fn new(source: S, fencing: watch::Receiver<Fencing>) -> Self {
        Self {
            source,
            fencing: Mutex::new(fencing),
        }
    }
}

impl<S: PlanSource> PlanSource for FencedPlans<S> {
    async fn plans(&self) -> Result<Vec<ReplicaPlan>, AgentError> {
        let workers_fenced = self.fencing.lock().await.borrow().workers;
        Ok(self
            .source
            .plans()
            .await?
            .into_iter()
            .filter(|plan| !(workers_fenced && plan.worker))
            .collect())
    }

    async fn changed(&self) {
        let mut fencing = self.fencing.lock().await;
        tokio::select! {
            _ = self.source.changed() => {}
            Ok(()) = fencing.changed() => {}
        }
    }
}

/// A node that never attached runs no ingress, since it has nothing current to serve. Fenced
/// workers stay stopped until the node reattaches, since the control plane may have moved them.
fn fencing(previous: Fencing, detached_for: Option<Duration>, isolated: bool) -> Fencing {
    Fencing {
        ingress: detached_for.is_none_or(|detached_for| {
            detached_for >= DETACHED_GRACE || (isolated && detached_for >= ISOLATED_INGRESS_GRACE)
        }),
        workers: detached_for.is_some_and(|detached_for| {
            detached_for >= ISOLATED_WORKER_GRACE && (isolated || previous.workers)
        }),
    }
}

async fn reachable(address: String) -> bool {
    tokio::time::timeout(PROBE_TIMEOUT, tokio::net::TcpStream::connect(address))
        .await
        .is_ok_and(|connected| connected.is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_ingress_through_a_control_plane_outage_but_not_a_partition() {
        let ingress =
            |detached_for, isolated| fencing(Fencing::default(), detached_for, isolated).ingress;
        let second = Duration::from_secs(1);
        assert!(ingress(None, false));
        assert!(!ingress(Some(Duration::ZERO), false));
        assert!(!ingress(Some(DETACHED_GRACE - second), false));
        assert!(ingress(Some(DETACHED_GRACE), false));
        assert!(!ingress(Some(ISOLATED_INGRESS_GRACE - second), true));
        assert!(ingress(Some(ISOLATED_INGRESS_GRACE), true));
    }

    #[test]
    fn stops_workers_only_when_isolated_and_until_reattached() {
        let second = Duration::from_secs(1);
        let long = Some(ISOLATED_WORKER_GRACE + second);
        let initial = Fencing::default();
        assert!(!fencing(initial, None, true).workers);
        assert!(!fencing(initial, Some(ISOLATED_WORKER_GRACE - second), true).workers);
        assert!(!fencing(initial, long, false).workers);

        let fenced = fencing(initial, long, true);
        assert!(fenced.workers);
        assert!(fencing(fenced, long, false).workers);
        assert!(!fencing(fenced, Some(Duration::ZERO), false).workers);
    }

    #[tokio::test]
    async fn leaves_out_workers_while_they_are_fenced() {
        let (fencing, receiver) = watch::channel(Fencing::default());
        let source = StaticPlans(vec![plan("api-0", false), plan("jobs-0", true)]);
        let fenced = FencedPlans::new(source, receiver);
        assert_eq!(fenced.plans().await.unwrap().len(), 2);

        fencing.send_replace(Fencing {
            ingress: true,
            workers: true,
        });
        fenced.changed().await;
        let running = fenced.plans().await.unwrap();
        assert_eq!(running, [plan("api-0", false)]);
    }

    #[tokio::test]
    async fn isolated_only_when_no_known_peer_answers() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let open = listener.local_addr().unwrap().to_string();
        let closed = {
            let unused = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            unused.local_addr().unwrap().to_string()
        };
        let isolated = |peers: Vec<String>| async move {
            Fence::new(watch::channel(false).1, watch::channel(peers).1)
                .isolated()
                .await
        };
        assert!(!isolated(Vec::new()).await);
        assert!(isolated(vec![closed.clone()]).await);
        assert!(!isolated(vec![closed, open]).await);
    }

    struct StaticPlans(Vec<ReplicaPlan>);

    impl PlanSource for StaticPlans {
        async fn plans(&self) -> Result<Vec<ReplicaPlan>, AgentError> {
            Ok(self.0.clone())
        }

        async fn changed(&self) {
            std::future::pending::<()>().await
        }
    }

    fn plan(replica: &str, worker: bool) -> ReplicaPlan {
        serde_json::from_value(serde_json::json!({
            "replicaId": replica,
            "serviceId": "api",
            "deploymentId": "d1",
            "image": "nginx",
            "resources": {
                "cpuLimit": 1.0,
                "memoryLimit": "1Gi",
                "request": { "cpu": 0.25, "memory": "512Mi" }
            },
            "oomPriority": "normal",
            "worker": worker
        }))
        .unwrap()
    }
}
