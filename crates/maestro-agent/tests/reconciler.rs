use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use maestro_agent::{
    AgentError, Attachment, ControlLink, DnsRecords, IngressWriter, LocalPlanSource, PlanSource,
    Reconciler, ReconcilerSettings, StatusBoard,
};
use maestro_core::{
    AgentMessage, Assignment, ByteSize, ControlMessage, DeploySpec, Deployment, DeploymentId,
    DeploymentStatus, DrainSpec, EffectiveResources, Millicores, NodeId, ReplicaId, ReplicaPhase,
    ReplicaPlan, ResolvedRequest, SecretsSpec, ServiceId, ServiceSpec, VolumeMount,
};
use maestro_runtime::FakeRuntime;
use maestro_store::{DiscoveryKeys, Mutation, StateMachine};
use tempfile::TempDir;
use tokio::sync::mpsc;

const NODE: NodeId = NodeId(1);
const IMAGE: &str = "nginx:1.27";

struct Harness {
    _directory: TempDir,
    state: Arc<StateMachine>,
    runtime: Arc<FakeRuntime>,
    board: StatusBoard,
    reconciler: Reconciler<FakeRuntime, LocalPlanSource>,
}

fn harness(max_restarts: Option<u32>) -> Harness {
    harness_with(
        DeploySpec {
            max_restarts,
            ..DeploySpec::default()
        },
        ReconcilerSettings::default(),
    )
}

fn harness_with(deploy: DeploySpec, settings: ReconcilerSettings) -> Harness {
    let directory = tempfile::tempdir().unwrap();
    let state = Arc::new(StateMachine::open(directory.path().join("state.redb")).unwrap());
    let spec = ServiceSpec {
        name: "API".to_string(),
        image: Some(IMAGE.to_string()),
        build: None,
        deploy,
        ingress: None,
        preview: None,
        network: None,
    };
    state
        .apply(&[
            Mutation::PutService {
                id: ServiceId::from("api"),
                spec: spec.clone(),
            },
            Mutation::CreateDeployment {
                deployment: Deployment {
                    id: DeploymentId::from("d1"),
                    service_id: ServiceId::from("api"),
                    spec,
                    status: DeploymentStatus::Deploying,
                    image: Some(IMAGE.to_string()),
                    failure: None,
                    created_at_ms: 1,
                    updated_at_ms: 1,
                    git_commit: None,
                    built_on: None,
                    version: None,
                    restart_of: None,
                },
            },
        ])
        .unwrap();
    let runtime = Arc::new(FakeRuntime::default());
    let board = StatusBoard::new();
    let reconciler = Reconciler::new(
        runtime.clone(),
        Arc::new(LocalPlanSource::new(
            state.clone(),
            test_key(),
            Arc::new(DiscoveryKeys::new("jwt-secret")),
            NODE,
        )),
        board.clone(),
        settings,
    );
    Harness {
        _directory: directory,
        state,
        runtime,
        board,
        reconciler,
    }
}

fn test_key() -> Arc<maestro_store::SecretKey> {
    Arc::new(maestro_store::SecretKey::from_bytes(&[5u8; 32]))
}

fn assignment(replica: &str, cpu: u32) -> Assignment {
    Assignment {
        replica_id: ReplicaId::from(replica),
        service_id: ServiceId::from("api"),
        deployment_id: DeploymentId::from("d1"),
        node_id: NODE,
        index: 0,
        image: IMAGE.to_string(),
        resources: EffectiveResources {
            cpu_limit: Millicores::new(cpu),
            memory_limit: ByteSize::new(4 << 30),
            request: ResolvedRequest {
                cpu: Millicores::new(250),
                memory: ByteSize::new(512 << 20),
            },
        },
        retiring_since_ms: None,
    }
}

fn assign(harness: &Harness, assignments: Vec<Assignment>) {
    harness
        .state
        .apply(&[Mutation::SetNodeAssignments {
            node_id: NODE,
            assignments,
        }])
        .unwrap();
}

fn start_draining(harness: &Harness, since_ms: u64) {
    harness
        .state
        .apply(&[Mutation::SetDeploymentStatus {
            service_id: ServiceId::from("api"),
            deployment_id: DeploymentId::from("d1"),
            status: DeploymentStatus::Draining,
            image: Some(IMAGE.to_string()),
            failure: None,
            at_ms: since_ms,
        }])
        .unwrap();
}

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn phase(harness: &Harness, replica: &str) -> Option<ReplicaPhase> {
    harness
        .board
        .get(&ReplicaId::from(replica))
        .map(|status| status.phase)
}

#[tokio::test(start_paused = true)]
async fn publishes_every_plan_before_slow_launches_finish() {
    let Harness {
        _directory: _kept,
        runtime,
        board,
        mut reconciler,
        state,
    } = harness(None);
    runtime.delay_pull("registry.example/slow:1", Duration::from_secs(60));
    let slow = Assignment {
        image: "registry.example/slow:1".to_string(),
        ..assignment("d1-0", 1000)
    };
    state
        .apply(&[Mutation::SetNodeAssignments {
            node_id: NODE,
            assignments: vec![slow, assignment("d1-1", 1000)],
        }])
        .unwrap();
    let plans = reconciler.plans();
    let pass = tokio::spawn(async move { reconciler.reconcile().await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!pass.is_finished());
    assert_eq!(
        plans
            .borrow()
            .iter()
            .map(|plan| plan.replica_id.to_string())
            .collect::<Vec<_>>(),
        ["d1-0", "d1-1"]
    );
    tokio::time::sleep(Duration::from_secs(60)).await;
    pass.await.unwrap().unwrap();
    assert!(board.get(&ReplicaId::from("d1-1")).is_some());
}

#[tokio::test(start_paused = true)]
async fn starts_assigned_replicas_with_limits() {
    let mut harness = harness(None);
    assign(
        &harness,
        vec![assignment("d1-0", 2000), assignment("d1-1", 2000)],
    );

    harness.reconciler.reconcile().await.unwrap();

    let spec = harness.runtime.spec("d1-0").unwrap();
    assert_eq!(spec.limits.cpu, Millicores::new(2000));
    assert_eq!(spec.limits.memory, ByteSize::new(4 << 30));
    assert_eq!(spec.cgroup_parent, "maestro-workloads.slice");
    assert_eq!(spec.labels["maestro.service"], "api");
    assert_eq!(phase(&harness, "d1-0"), Some(ReplicaPhase::Healthy));
    assert!(
        harness
            .board
            .get(&ReplicaId::from("d1-1"))
            .unwrap()
            .ip
            .is_some()
    );
}

#[tokio::test(start_paused = true)]
async fn restarts_exited_replicas_with_backoff() {
    let mut harness = harness(None);
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();

    harness.runtime.exit("d1-0", 1);
    harness.reconciler.reconcile().await.unwrap();
    assert_eq!(phase(&harness, "d1-0"), Some(ReplicaPhase::Restarting));
    assert_eq!(harness.runtime.start_count("d1-0"), 1);

    harness.reconciler.reconcile().await.unwrap();
    assert_eq!(harness.runtime.start_count("d1-0"), 1);

    tokio::time::advance(Duration::from_secs(6)).await;
    harness.reconciler.reconcile().await.unwrap();
    assert_eq!(harness.runtime.start_count("d1-0"), 2);
    assert_eq!(phase(&harness, "d1-0"), Some(ReplicaPhase::Healthy));
    assert_eq!(
        harness
            .board
            .get(&ReplicaId::from("d1-0"))
            .unwrap()
            .restarts,
        1
    );
}

#[tokio::test(start_paused = true)]
async fn gives_up_after_max_restarts() {
    let mut harness = harness(Some(1));
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();

    harness.runtime.exit("d1-0", 1);
    harness.reconciler.reconcile().await.unwrap();
    tokio::time::advance(Duration::from_secs(6)).await;
    harness.reconciler.reconcile().await.unwrap();
    harness.runtime.exit("d1-0", 1);
    harness.reconciler.reconcile().await.unwrap();

    assert_eq!(phase(&harness, "d1-0"), Some(ReplicaPhase::Failed));
    tokio::time::advance(Duration::from_secs(600)).await;
    harness.reconciler.reconcile().await.unwrap();
    assert_eq!(harness.runtime.start_count("d1-0"), 2);
}

#[tokio::test(start_paused = true)]
async fn retires_unassigned_replicas() {
    let mut harness = harness(None);
    assign(
        &harness,
        vec![assignment("d1-0", 1000), assignment("d1-1", 1000)],
    );
    harness.reconciler.reconcile().await.unwrap();

    assign(&harness, vec![assignment("d1-1", 1000)]);
    harness.reconciler.reconcile().await.unwrap();

    assert!(harness.runtime.spec("d1-0").is_none());
    assert!(harness.board.get(&ReplicaId::from("d1-0")).is_none());
    assert!(harness.runtime.spec("d1-1").is_some());
    assert_eq!(
        harness.runtime.stop_grace("d1-0"),
        Some(Duration::from_secs(10))
    );
}

#[tokio::test(start_paused = true)]
async fn gives_replicas_their_stop_grace_period_without_holding_up_the_node() {
    let mut harness = harness_with(
        DeploySpec {
            stop_grace_period: Some("2m".to_string()),
            ..DeploySpec::default()
        },
        ReconcilerSettings::default(),
    );
    assign(
        &harness,
        vec![assignment("d1-0", 1000), assignment("d1-1", 1000)],
    );
    harness.reconciler.reconcile().await.unwrap();
    harness.runtime.delay_exit("d1-0", Duration::from_secs(90));

    assign(&harness, vec![assignment("d1-1", 1000)]);
    harness.reconciler.reconcile().await.unwrap();
    tokio::task::yield_now().await;

    assert_eq!(
        harness.runtime.stop_grace("d1-0"),
        Some(Duration::from_secs(120))
    );
    assert!(harness.runtime.spec("d1-0").is_some());
    harness.reconciler.reconcile().await.unwrap();
    assert_eq!(harness.runtime.start_count("d1-1"), 1);

    tokio::time::sleep(Duration::from_secs(91)).await;
    harness.reconciler.reconcile().await.unwrap();
    assert!(harness.runtime.spec("d1-0").is_none());
    assert!(harness.board.get(&ReplicaId::from("d1-0")).is_none());
}

#[tokio::test(start_paused = true)]
async fn gives_a_drained_replica_the_rest_of_its_drain_timeout_to_exit() {
    let mut harness = harness_with(
        DeploySpec {
            drain: Some(DrainSpec {
                check_path: None,
                timeout: Some("30m".to_string()),
            }),
            ..DeploySpec::default()
        },
        ReconcilerSettings::default(),
    );
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();
    start_draining(&harness, unix_now_ms() - 5 * 60 * 1000);
    harness.reconciler.reconcile().await.unwrap();
    harness
        .board
        .update(&ReplicaId::from("d1-0"), |status| status.drained = true);

    assign(&harness, Vec::new());
    harness.reconciler.reconcile().await.unwrap();
    tokio::task::yield_now().await;

    let grace = harness.runtime.stop_grace("d1-0").unwrap();
    assert!(grace > Duration::from_secs(24 * 60) && grace <= Duration::from_secs(25 * 60));
}

#[tokio::test(start_paused = true)]
async fn gives_a_replica_stopped_mid_drain_only_its_stop_grace_period() {
    let mut harness = harness_with(
        DeploySpec {
            drain: Some(DrainSpec {
                check_path: Some("/can-stop".to_string()),
                timeout: Some("6h".to_string()),
            }),
            stop_grace_period: Some("45s".to_string()),
            ..DeploySpec::default()
        },
        ReconcilerSettings::default(),
    );
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();
    start_draining(&harness, unix_now_ms());
    harness.reconciler.reconcile().await.unwrap();

    assign(&harness, Vec::new());
    harness.reconciler.reconcile().await.unwrap();
    tokio::task::yield_now().await;

    assert_eq!(
        harness.runtime.stop_grace("d1-0"),
        Some(Duration::from_secs(45))
    );
}

#[tokio::test(start_paused = true)]
async fn uses_the_stop_grace_period_once_the_drain_timeout_has_passed() {
    let mut harness = harness_with(
        DeploySpec {
            drain: Some(DrainSpec {
                check_path: None,
                timeout: Some("30m".to_string()),
            }),
            stop_grace_period: Some("45s".to_string()),
            ..DeploySpec::default()
        },
        ReconcilerSettings::default(),
    );
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();
    start_draining(&harness, unix_now_ms() - 31 * 60 * 1000);
    harness.reconciler.reconcile().await.unwrap();

    assign(&harness, Vec::new());
    harness.reconciler.reconcile().await.unwrap();
    tokio::task::yield_now().await;

    assert_eq!(
        harness.runtime.stop_grace("d1-0"),
        Some(Duration::from_secs(45))
    );
}

#[tokio::test(start_paused = true)]
async fn replaces_a_changed_replica_in_the_background_when_it_has_a_long_grace() {
    let mut harness = harness_with(
        DeploySpec {
            stop_grace_period: Some("2m".to_string()),
            ..DeploySpec::default()
        },
        ReconcilerSettings::default(),
    );
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();
    harness.runtime.delay_exit("d1-0", Duration::from_secs(60));

    assign(&harness, vec![assignment("d1-0", 3000)]);
    harness.reconciler.reconcile().await.unwrap();
    tokio::task::yield_now().await;
    harness.reconciler.reconcile().await.unwrap();
    assert_eq!(harness.runtime.start_count("d1-0"), 1);
    assert_eq!(
        harness.runtime.spec("d1-0").unwrap().limits.cpu,
        Millicores::new(1000)
    );

    tokio::time::sleep(Duration::from_secs(61)).await;
    harness.reconciler.reconcile().await.unwrap();
    assert_eq!(harness.runtime.start_count("d1-0"), 2);
    assert_eq!(
        harness.runtime.spec("d1-0").unwrap().limits.cpu,
        Millicores::new(3000)
    );
}

#[tokio::test(start_paused = true)]
async fn does_not_restart_a_draining_replica_that_exits() {
    let mut harness = harness_with(
        DeploySpec {
            drain: Some(DrainSpec {
                check_path: None,
                timeout: Some("6h".to_string()),
            }),
            ..DeploySpec::default()
        },
        ReconcilerSettings::default(),
    );
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();
    start_draining(&harness, unix_now_ms());
    harness.reconciler.reconcile().await.unwrap();

    harness.runtime.exit("d1-0", 0);
    harness.reconciler.reconcile().await.unwrap();
    tokio::time::sleep(Duration::from_secs(60)).await;
    harness.reconciler.reconcile().await.unwrap();

    assert_eq!(harness.runtime.start_count("d1-0"), 1);
    assert!(harness.runtime.spec("d1-0").is_none());
    assert!(harness.board.get(&ReplicaId::from("d1-0")).unwrap().drained);
}

#[tokio::test(start_paused = true)]
async fn recreates_replica_when_plan_changes() {
    let mut harness = harness(None);
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();

    assign(&harness, vec![assignment("d1-0", 3000)]);
    harness.reconciler.reconcile().await.unwrap();

    assert_eq!(harness.runtime.start_count("d1-0"), 2);
    assert_eq!(
        harness.runtime.spec("d1-0").unwrap().limits.cpu,
        Millicores::new(3000)
    );

    harness
        .reconciler
        .record_event(maestro_runtime::RuntimeEvent::Exited {
            id: "d1-0".to_string(),
            exit_code: 0,
        });
    assert_eq!(phase(&harness, "d1-0"), Some(ReplicaPhase::Healthy));
}

#[tokio::test(start_paused = true)]
async fn reports_pull_failures_and_retries() {
    let mut harness = harness(None);
    harness.runtime.fail_image(IMAGE);
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();

    let status = harness.board.get(&ReplicaId::from("d1-0")).unwrap();
    assert_eq!(status.phase, ReplicaPhase::Restarting);
    assert!(status.last_error.unwrap().contains("fake pull failure"));
    assert_eq!(harness.runtime.start_count("d1-0"), 0);
}

#[tokio::test(start_paused = true)]
async fn adopts_running_replicas_after_agent_restart() {
    let mut harness = harness(None);
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();
    let ip = harness.board.get(&ReplicaId::from("d1-0")).unwrap().ip;

    let restarted_board = StatusBoard::new();
    let mut restarted = Reconciler::new(
        harness.runtime.clone(),
        Arc::new(LocalPlanSource::new(
            harness.state.clone(),
            test_key(),
            Arc::new(DiscoveryKeys::new("jwt-secret")),
            NODE,
        )),
        restarted_board.clone(),
        ReconcilerSettings::default(),
    );
    restarted.reconcile().await.unwrap();

    let adopted = restarted_board.get(&ReplicaId::from("d1-0")).unwrap();
    assert_eq!(adopted.phase, ReplicaPhase::Healthy);
    assert_eq!(adopted.ip, ip);
    assert_eq!(harness.runtime.start_count("d1-0"), 1);
}

#[tokio::test(start_paused = true)]
async fn gives_every_replica_the_env_and_its_own_secrets_file() {
    let scratch = tempfile::tempdir().unwrap();
    let secrets_dir = scratch.path().join("secrets");
    let key = test_key();
    let deploy = DeploySpec {
        env: maestro_core::EnvSpec {
            items: [("API_URL".to_string(), key.seal("https://api.internal"))].into(),
            ..maestro_core::EnvSpec::default()
        },
        secrets: Some(SecretsSpec {
            mount_path: "/app/.env".to_string(),
            source: None,
            items: [("TOKEN".to_string(), key.seal("s3cret"))].into(),
            comments: Default::default(),
        }),
        ..DeploySpec::default()
    };
    let mut harness = harness_with(
        deploy,
        ReconcilerSettings {
            secrets_dir,
            ..ReconcilerSettings::default()
        },
    );
    let second = Assignment {
        index: 1,
        ..assignment("d1-1", 1000)
    };
    assign(&harness, vec![assignment("d1-0", 1000), second]);
    harness.reconciler.reconcile().await.unwrap();

    let secret_files = ["d1-0", "d1-1"].map(|replica| {
        let container = harness.runtime.spec(replica).unwrap();
        assert_eq!(container.env["API_URL"], "https://api.internal");
        let secrets = container
            .mounts
            .iter()
            .find(|mount| mount.destination == "/app/.env")
            .unwrap()
            .source
            .clone();
        assert_eq!(
            std::fs::read_to_string(&secrets).unwrap(),
            "TOKEN=\"s3cret\"\n"
        );
        secrets
    });
    assert_ne!(secret_files[0], secret_files[1]);
    assert_eq!(
        harness.runtime.spec("d1-1").unwrap().env["MAESTRO_REPLICA_INDEX"],
        "1"
    );
}

#[tokio::test(start_paused = true)]
async fn mounts_volumes_and_a_private_secrets_file() {
    let scratch = tempfile::tempdir().unwrap();
    let secrets_dir = scratch.path().join("secrets");
    let volume = scratch.path().join("data");
    let deploy = DeploySpec {
        volumes: vec![VolumeMount {
            host_path: volume.to_string_lossy().to_string(),
            mount_path: "/data".to_string(),
            read_only: false,
            owner: None,
        }],
        secrets: Some(SecretsSpec {
            mount_path: "/run/app.env".to_string(),
            source: None,
            items: [("TOKEN".to_string(), "s3cret".to_string())].into(),
            comments: Default::default(),
        }),
        ..DeploySpec::default()
    };
    let mut harness = harness_with(
        deploy,
        ReconcilerSettings {
            secrets_dir: secrets_dir.clone(),
            volume_roots: vec![scratch.path().to_path_buf()],
            ..ReconcilerSettings::default()
        },
    );
    assign(&harness, vec![assignment("d1-0", 1000)]);
    harness.reconciler.reconcile().await.unwrap();

    let mounts = harness.runtime.spec("d1-0").unwrap().mounts;
    assert!(volume.is_dir());
    assert_eq!(mounts[0].destination, "/data");
    assert!(!mounts[0].read_only);
    assert_eq!(mounts[1].destination, "/run/app.env");
    assert!(mounts[1].read_only);
    assert_eq!(
        std::fs::read_to_string(&mounts[1].source).unwrap(),
        "TOKEN=\"s3cret\"\n"
    );

    assign(&harness, vec![]);
    harness.reconciler.reconcile().await.unwrap();
    assert!(!mounts[1].source.exists());
}

#[tokio::test]
async fn stays_idle_between_plans_from_the_control_plane() {
    let directory = tempfile::tempdir().unwrap();
    let link = ChannelLink::default();
    let (attachment, source) = Attachment::new(
        link.clone(),
        NODE,
        vec!["10.0.0.1:7400".to_string()],
        StatusBoard::new(),
        IngressWriter::new(directory.path().to_path_buf(), &[80]),
        DnsRecords::default(),
        None,
    );
    let reads = Arc::new(AtomicUsize::new(0));
    let reconciler = Reconciler::new(
        Arc::new(FakeRuntime::default()),
        Arc::new(CountedPlans {
            source,
            reads: reads.clone(),
        }),
        StatusBoard::new(),
        ReconcilerSettings::default(),
    );
    tokio::spawn(attachment.run());
    tokio::spawn(reconciler.run());

    let (_from_agent, to_agent) = link.session().await;
    to_agent
        .send(ControlMessage::Plans { plans: Vec::new() })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(reads.load(Ordering::SeqCst) < 10);
}

type ControlEnd = (mpsc::Receiver<AgentMessage>, mpsc::Sender<ControlMessage>);

#[derive(Clone, Default)]
struct ChannelLink {
    sessions: Arc<Mutex<Vec<ControlEnd>>>,
}

impl ChannelLink {
    async fn session(&self) -> ControlEnd {
        loop {
            let session = self.sessions.lock().unwrap().pop();
            match session {
                Some(session) => break session,
                None => tokio::task::yield_now().await,
            }
        }
    }
}

impl ControlLink for ChannelLink {
    async fn connect(
        &self,
        _target: &str,
    ) -> Result<(mpsc::Sender<AgentMessage>, mpsc::Receiver<ControlMessage>), String> {
        let (agent_sender, agent_receiver) = mpsc::channel(16);
        let (control_sender, control_receiver) = mpsc::channel(16);
        self.sessions
            .lock()
            .unwrap()
            .push((agent_receiver, control_sender));
        Ok((agent_sender, control_receiver))
    }
}

struct CountedPlans<S: PlanSource> {
    source: S,
    reads: Arc<AtomicUsize>,
}

impl<S: PlanSource> PlanSource for CountedPlans<S> {
    async fn plans(&self) -> Result<Vec<ReplicaPlan>, AgentError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.source.plans().await
    }

    async fn changed(&self) {
        self.source.changed().await
    }
}
