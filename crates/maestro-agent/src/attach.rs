use std::future::Future;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use maestro_core::{AgentMessage, ControlMessage, NodeId, ReplicaPlan};
use tokio::sync::{Mutex, mpsc, watch};

use crate::discovery::DiscoveryState;
use crate::dns::DnsRecords;
use crate::error::AgentError;
use crate::ingress::IngressWriter;
use crate::source::PlanSource;
use crate::status::StatusBoard;
use crate::wireguard::{MeshConfig, WireGuardMesh};

const HEARTBEAT: Duration = Duration::from_secs(5);
const RECONNECT_MIN: Duration = Duration::from_millis(500);
const RECONNECT_MAX: Duration = Duration::from_secs(10);

pub trait ControlLink: Send + Sync + 'static {
    fn connect(
        &self,
        target: &str,
    ) -> impl Future<
        Output = Result<(mpsc::Sender<AgentMessage>, mpsc::Receiver<ControlMessage>), String>,
    > + Send;
}

pub struct StreamPlanSource {
    plans: Mutex<watch::Receiver<Vec<ReplicaPlan>>>,
    initialized: watch::Receiver<bool>,
}

pub struct Attachment<L: ControlLink> {
    link: L,
    node_id: NodeId,
    seeds: Vec<String>,
    board: StatusBoard,
    plans: watch::Sender<Vec<ReplicaPlan>>,
    initialized: watch::Sender<bool>,
    attached: watch::Sender<bool>,
    members: watch::Sender<Option<Vec<NodeId>>>,
    node_addresses: watch::Sender<Vec<IpAddr>>,
    peer_addresses: watch::Sender<Vec<String>>,
    telemetry_failing: Arc<AtomicBool>,
    system_ips: Arc<RwLock<Vec<IpAddr>>>,
    discovery: DiscoveryState,
    ingress: IngressWriter,
    dns: DnsRecords,
    mesh: Option<(WireGuardMesh, MeshConfig)>,
}

enum SessionEnd {
    Disconnected,
    Redirected(Option<String>),
}

impl<L: ControlLink> Attachment<L> {
    pub fn new(
        link: L,
        node_id: NodeId,
        seeds: Vec<String>,
        board: StatusBoard,
        ingress: IngressWriter,
        dns: DnsRecords,
        mesh: Option<(WireGuardMesh, MeshConfig)>,
    ) -> (Self, StreamPlanSource) {
        let (plans, plans_receiver) = watch::channel(Vec::new());
        let (initialized, initialized_receiver) = watch::channel(false);
        let attachment = Self {
            link,
            node_id,
            seeds,
            board,
            plans,
            initialized,
            attached: watch::channel(false).0,
            members: watch::channel(None).0,
            node_addresses: watch::channel(Vec::new()).0,
            peer_addresses: watch::channel(Vec::new()).0,
            telemetry_failing: Arc::default(),
            system_ips: Arc::default(),
            discovery: DiscoveryState::default(),
            ingress,
            dns,
            mesh,
        };
        let source = StreamPlanSource {
            plans: Mutex::new(plans_receiver),
            initialized: initialized_receiver,
        };
        (attachment, source)
    }

    pub fn attached(&self) -> watch::Receiver<bool> {
        self.attached.subscribe()
    }

    pub fn node_addresses(&self) -> watch::Receiver<Vec<IpAddr>> {
        self.node_addresses.subscribe()
    }

    pub fn peer_addresses(&self) -> watch::Receiver<Vec<String>> {
        self.peer_addresses.subscribe()
    }

    pub fn members(&self) -> watch::Receiver<Option<Vec<NodeId>>> {
        self.members.subscribe()
    }

    /// Set while the node's telemetry cannot store logs; reported to the control plane, which
    /// drains the node once it stays set.
    pub fn telemetry_failing(&self) -> Arc<AtomicBool> {
        self.telemetry_failing.clone()
    }

    pub fn discovery(&self) -> DiscoveryState {
        self.discovery.clone()
    }

    pub fn system_ips(&self) -> Arc<RwLock<Vec<IpAddr>>> {
        self.system_ips.clone()
    }

    pub async fn run(mut self) {
        let mut leader_hint: Option<String> = None;
        let mut seed_index = 0;
        let mut backoff = RECONNECT_MIN;
        loop {
            let target = leader_hint.take().unwrap_or_else(|| {
                seed_index = (seed_index + 1) % self.seeds.len().max(1);
                self.seeds.get(seed_index).cloned().unwrap_or_default()
            });
            match self.link.connect(&target).await {
                Ok((sender, receiver)) => {
                    tracing::info!(%target, "attached to the control plane");
                    backoff = RECONNECT_MIN;
                    let ended = self.session(sender, receiver).await;
                    self.attached.send_replace(false);
                    match ended {
                        SessionEnd::Redirected(leader) => leader_hint = leader,
                        SessionEnd::Disconnected => {
                            tracing::info!(%target, "control stream closed; reconnecting")
                        }
                    }
                }
                Err(error) => {
                    tracing::debug!(%target, %error, "failed to attach to control plane");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(RECONNECT_MAX);
                }
            }
        }
    }

    async fn session(
        &mut self,
        sender: mpsc::Sender<AgentMessage>,
        mut receiver: mpsc::Receiver<ControlMessage>,
    ) -> SessionEnd {
        let mut board_changes = self.board.subscribe();
        let mut heartbeat = tokio::time::interval(HEARTBEAT);
        let hello = AgentMessage::Hello {
            node_id: self.node_id,
        };
        match sender.send(hello).await {
            Err(_) => closed(&mut receiver).await,
            Ok(()) => loop {
                tokio::select! {
                    _ = heartbeat.tick() => {
                        if self.report(&sender).await.is_err() {
                            break closed(&mut receiver).await;
                        }
                    }
                    _ = board_changes.changed() => {
                        if self.report(&sender).await.is_err() {
                            break closed(&mut receiver).await;
                        }
                    }
                    message = receiver.recv() => match message {
                        None => break SessionEnd::Disconnected,
                        Some(ControlMessage::NotLeader { leader }) => break SessionEnd::Redirected(leader),
                        Some(message) => self.apply(message).await,
                    },
                }
            },
        }
    }

    async fn report(
        &self,
        sender: &mpsc::Sender<AgentMessage>,
    ) -> Result<(), mpsc::error::SendError<AgentMessage>> {
        let system_ips = self
            .system_ips
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        sender
            .send(AgentMessage::Replicas {
                statuses: self.board.snapshot(),
                telemetry_failing: self.telemetry_failing.load(Ordering::Relaxed),
                system_ips,
            })
            .await
    }

    async fn apply(&mut self, message: ControlMessage) {
        match message {
            ControlMessage::Plans { plans } => {
                self.plans.send_replace(plans);
                self.initialized.send_replace(true);
                self.attached.send_replace(true);
            }
            ControlMessage::Routes {
                table,
                dns,
                discovery,
            } => {
                if let Err(error) = self.ingress.write(&table).await {
                    tracing::warn!(%error, "failed to write ingress config");
                }
                self.dns.replace(dns.into_iter().collect());
                self.discovery.replace(discovery);
            }
            ControlMessage::Mesh { peers, members } => {
                if !members.is_empty() {
                    self.members.send_replace(Some(members));
                }
                self.node_addresses
                    .send_replace(peers.iter().map(|peer| peer.endpoint.ip()).collect());
                self.peer_addresses.send_replace(
                    peers
                        .iter()
                        .map(|peer| peer.address.clone())
                        .filter(|address| !address.is_empty())
                        .collect(),
                );
                if let Some((mesh, template)) = &self.mesh {
                    let config = MeshConfig {
                        peers,
                        ..template.clone()
                    };
                    if let Err(error) = mesh.apply(&config).await {
                        tracing::warn!(%error, "failed to apply the WireGuard mesh");
                    }
                }
            }
            ControlMessage::NotLeader { .. } => {}
        }
    }
}

impl PlanSource for StreamPlanSource {
    async fn plans(&self) -> Result<Vec<ReplicaPlan>, AgentError> {
        let initialized = *self.initialized.clone().borrow_and_update();
        match initialized {
            true => Ok(self.plans.lock().await.borrow_and_update().clone()),
            false => Err(AgentError::Host(
                "waiting for the first plan from the control plane".to_string(),
            )),
        }
    }

    async fn changed(&self) {
        let mut plans = self.plans.lock().await;
        if plans.changed().await.is_err() {
            std::future::pending::<()>().await
        }
    }
}

/// A voter that is not the leader answers with a redirect and closes the stream at once, which
/// can fail the agent's next send before the redirect is read; it is still in the receiver.
async fn closed(receiver: &mut mpsc::Receiver<ControlMessage>) -> SessionEnd {
    loop {
        match receiver.recv().await {
            Some(ControlMessage::NotLeader { leader }) => break SessionEnd::Redirected(leader),
            Some(_) => {}
            None => break SessionEnd::Disconnected,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use maestro_core::{
        ByteSize, DeploymentId, EffectiveResources, Millicores, OomPriority, ReplicaId,
        ResolvedRequest, RouteTable, ServiceId,
    };

    use super::*;

    type ControlEnd = (mpsc::Receiver<AgentMessage>, mpsc::Sender<ControlMessage>);

    #[derive(Clone, Default)]
    struct FakeLink {
        attempts: Arc<Mutex<Vec<String>>>,
        sessions: Arc<Mutex<Vec<ControlEnd>>>,
        redirect: Arc<Mutex<Option<String>>>,
    }

    impl ControlLink for FakeLink {
        async fn connect(
            &self,
            target: &str,
        ) -> Result<(mpsc::Sender<AgentMessage>, mpsc::Receiver<ControlMessage>), String> {
            self.attempts.lock().unwrap().push(target.to_string());
            let (agent_sender, agent_receiver) = mpsc::channel(16);
            let (control_sender, control_receiver) = mpsc::channel(16);
            let redirect = self.redirect.lock().unwrap().take();
            match redirect {
                Some(leader) => control_sender
                    .try_send(ControlMessage::NotLeader {
                        leader: Some(leader),
                    })
                    .unwrap(),
                None => self
                    .sessions
                    .lock()
                    .unwrap()
                    .push((agent_receiver, control_sender)),
            }
            Ok((agent_sender, control_receiver))
        }
    }

    impl FakeLink {
        async fn next_session(&self) -> ControlEnd {
            loop {
                let session = self.sessions.lock().unwrap().pop();
                match session {
                    Some(session) => break session,
                    None => tokio::task::yield_now().await,
                }
            }
        }
    }

    fn plan() -> ReplicaPlan {
        ReplicaPlan {
            replica_id: ReplicaId::from("d1-0"),
            service_id: ServiceId::from("api"),
            deployment_id: DeploymentId::from("d1"),
            image: "nginx".to_string(),
            resources: EffectiveResources {
                cpu_limit: Millicores::new(1000),
                memory_limit: ByteSize::new(1 << 30),
                request: ResolvedRequest {
                    cpu: Millicores::new(250),
                    memory: ByteSize::new(512 << 20),
                },
            },
            oom_priority: OomPriority::Normal,
            command: None,
            env: BTreeMap::new(),
            healthcheck: None,
            max_restarts: None,
            volumes: Vec::new(),
            secrets: None,
            image_source: None,
            egress: Vec::new(),
            drain_check: None,
            drain_deadline_ms: None,
            stop_grace_secs: None,
            worker: false,
        }
    }

    fn attachment(
        link: FakeLink,
    ) -> (
        Attachment<FakeLink>,
        StreamPlanSource,
        DnsRecords,
        tempfile::TempDir,
    ) {
        let directory = tempfile::tempdir().unwrap();
        let dns = DnsRecords::default();
        let (attachment, source) = Attachment::new(
            link,
            NodeId(7),
            vec!["10.0.0.1:7400".to_string()],
            StatusBoard::new(),
            IngressWriter::new(directory.path().to_path_buf(), &[80]),
            dns.clone(),
            None,
        );
        (attachment, source, dns, directory)
    }

    #[tokio::test]
    async fn applies_plans_and_routes_from_the_leader() {
        let link = FakeLink::default();
        let (attachment, source, dns, _directory) = attachment(link.clone());
        assert!(source.plans().await.is_err());
        tokio::spawn(attachment.run());

        let (mut from_agent, to_agent) = link.next_session().await;
        assert_eq!(
            from_agent.recv().await,
            Some(AgentMessage::Hello { node_id: NodeId(7) })
        );
        to_agent
            .send(ControlMessage::Plans {
                plans: vec![plan()],
            })
            .await
            .unwrap();
        to_agent
            .send(ControlMessage::Routes {
                table: RouteTable::default(),
                dns: BTreeMap::from([(
                    "api.dev.maestro".to_string(),
                    vec!["10.200.1.2".parse().unwrap()],
                )]),
                discovery: Default::default(),
            })
            .await
            .unwrap();
        source.changed().await;
        assert_eq!(source.plans().await.unwrap(), vec![plan()]);
        while dns.lookup("api.dev.maestro").is_none() {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn waits_for_new_plans_once_the_current_ones_are_read() {
        let link = FakeLink::default();
        let (attachment, source, _dns, _directory) = attachment(link.clone());
        tokio::spawn(attachment.run());

        let (_from_agent, to_agent) = link.next_session().await;
        to_agent
            .send(ControlMessage::Plans {
                plans: vec![plan()],
            })
            .await
            .unwrap();
        source.changed().await;
        assert_eq!(source.plans().await.unwrap(), vec![plan()]);
        let idle = tokio::time::timeout(Duration::from_secs(60), source.changed()).await;
        assert!(idle.is_err());

        to_agent
            .send(ControlMessage::Plans { plans: Vec::new() })
            .await
            .unwrap();
        source.changed().await;
        assert_eq!(source.plans().await.unwrap(), Vec::new());
    }

    #[tokio::test]
    async fn follows_a_redirect_from_a_voter_that_closes_the_stream_right_away() {
        let link = FakeLink {
            redirect: Arc::new(Mutex::new(Some("10.0.0.3:7400".to_string()))),
            ..FakeLink::default()
        };
        let (attachment, _source, _dns, _directory) = attachment(link.clone());
        tokio::spawn(attachment.run());

        let _leader = link.next_session().await;
        assert_eq!(
            *link.attempts.lock().unwrap(),
            ["10.0.0.1:7400", "10.0.0.3:7400"]
        );
    }

    #[tokio::test]
    async fn follows_leader_redirects_and_keeps_plans_on_disconnect() {
        let link = FakeLink::default();
        let (attachment, source, _dns, _directory) = attachment(link.clone());
        tokio::spawn(attachment.run());

        let (_from_agent, to_agent) = link.next_session().await;
        to_agent
            .send(ControlMessage::Plans {
                plans: vec![plan()],
            })
            .await
            .unwrap();
        source.changed().await;
        to_agent
            .send(ControlMessage::NotLeader {
                leader: Some("10.0.0.2:7400".to_string()),
            })
            .await
            .unwrap();

        let _second = link.next_session().await;
        assert_eq!(
            link.attempts.lock().unwrap().last().unwrap(),
            "10.0.0.2:7400"
        );
        assert_eq!(source.plans().await.unwrap(), vec![plan()]);
    }
}
