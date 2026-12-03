use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::Instant;

const CHECK_INTERVAL: Duration = Duration::from_secs(5);
const PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// A node that only lost the control plane, while its peers are still reachable, keeps serving
/// through leader changes and control-plane outages for this long.
const DETACHED_GRACE: Duration = Duration::from_secs(5 * 60);
/// A detached node that cannot reach any peer either is partitioned off. It stops taking traffic
/// before the control plane, which expires it about 45 seconds in, reschedules its replicas.
const ISOLATED_INGRESS_GRACE: Duration = Duration::from_secs(20);

/// What a node stops doing while it is cut off from the control plane.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Fencing {
    pub ingress: bool,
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
            fencing: watch::channel(fencing(None, false)).0,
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
            let next = fencing(detached_for, isolated);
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

/// A node that never attached runs no ingress, since it has nothing current to serve.
fn fencing(detached_for: Option<Duration>, isolated: bool) -> Fencing {
    Fencing {
        ingress: detached_for.is_none_or(|detached_for| {
            detached_for >= DETACHED_GRACE || (isolated && detached_for >= ISOLATED_INGRESS_GRACE)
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
        assert!(fencing(None, false).ingress);
        assert!(!fencing(Some(Duration::ZERO), false).ingress);
        assert!(!fencing(Some(DETACHED_GRACE - Duration::from_secs(1)), false).ingress);
        assert!(fencing(Some(DETACHED_GRACE), false).ingress);
        assert!(!fencing(Some(ISOLATED_INGRESS_GRACE - Duration::from_secs(1)), true).ingress);
        assert!(fencing(Some(ISOLATED_INGRESS_GRACE), true).ingress);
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
}
