use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Context;
use clap::Args;
use maestro_agent::{
    ADMIN_PORT, Attachment, DnsRecords, DnsServer, EgressFirewall, EgressPolicy, Fence,
    FencedPlans, HealthMonitor, HostCommandRunner, IngressWriter, MeshConfig, PANEL_SOCKET_FILE,
    PeerClusters, Reconciler, ReconcilerSettings, StatusBoard, SystemSupervisor, TailnetDiscovery,
    TailscaleNode, TunnelConnectors, WIREGUARD_INTERFACE, WIREGUARD_PORT, WireGuardMesh,
    apply_workload_slice_limits, detect_capacity, discover_tailnet, load_or_generate_key,
    publish_replica_manifest, reset_stale_bridge, serve_denied, system_reserve,
    tailscale_container, traefik_container, upstream_resolvers, write_panel_serve_config,
};
use maestro_control::{ApiAuth, MAX_TOKEN_TTL};
use maestro_core::{
    ClusterConfig, DISCOVERY_PORT, NodeRecord, NodeRole, NodeState, WireGuardInfo,
    cluster_dns_label, cluster_domain, subnet_gateway,
};
use maestro_proto::pb::node_server::NodeServer;
use maestro_proto::{CertRole, ClusterCa, NodeCredentials};
use maestro_runtime::{CniNetwork, ContainerdRuntime, ContainerdSettings};
use maestro_store::Mutation;
use tokio::task::JoinSet;

use crate::contexts;
use crate::control_link::GrpcControlLink;
use crate::control_plane::{self, ControlPlaneSettings};
use crate::discovery::serve_discovery;
use crate::identity::NodeIdentity;
use crate::join::grpc_address;
use crate::log_driver;
use crate::node_service::{MeshImageFetcher, NodeClients, NodeService};
use crate::unix_http;

const DEFAULT_ADVERTISE: &str = "127.0.0.1:7400";
const LEADER_TIMEOUT: Duration = Duration::from_secs(30);
const DNS_PORT: u16 = 53;
const REPLICA_MANIFEST: &str = "/run/maestro/replicas.json";
const TAILSCALE_SOCKET_DIR: &str = "/run/maestro/tailscale";
const CONTAINERD_NAMESPACE: &str = "maestro";
const BRIDGE_NAME: &str = "maestro0";
const TELEMETRY_CHECK_INTERVAL: Duration = Duration::from_secs(15);
const TELEMETRY_CHECK_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_CNI_DIRS: [&str; 3] = ["/usr/local/libexec/cni", "/opt/cni/bin", "/usr/lib/cni"];

#[derive(Args)]
pub struct InitArgs {
    #[arg(long, default_value = "/var/lib/maestro")]
    data_dir: PathBuf,
    #[arg(long, default_value = DEFAULT_ADVERTISE)]
    advertise: String,
    #[arg(long)]
    config: Option<String>,
}

impl InitArgs {
    pub fn new(data_dir: PathBuf, advertise: String, config: String) -> Self {
        Self {
            data_dir,
            advertise,
            config: Some(config),
        }
    }
}

#[derive(Args)]
pub struct AgentArgs {
    #[arg(long, default_value = "/var/lib/maestro")]
    data_dir: PathBuf,
    #[arg(long)]
    config: Option<String>,
    #[arg(long, default_value = "127.0.0.1:3000")]
    listen: SocketAddr,
    #[arg(long, default_value = "/run/maestro/api/api.sock")]
    api_socket: PathBuf,
    #[arg(long, default_value = "/run/containerd/containerd.sock")]
    containerd_socket: PathBuf,
    #[arg(long)]
    admin_source: Option<PathBuf>,
    #[arg(long, default_value = "/run/maestro/telemetry.sock")]
    telemetry_socket: PathBuf,
    #[arg(long)]
    grpc_listen: Option<SocketAddr>,
}

pub async fn init(args: InitArgs) -> anyhow::Result<()> {
    let config = load_config(args.config.as_deref())?;
    config.encryption_key()?;
    config.jwt_secret_key()?;
    config.join_secret()?;
    let identity =
        NodeIdentity::bootstrap(&args.data_dir, &args.advertise, config.cluster.clone())?;
    let pki_dir = args.data_dir.join("pki");
    if !pki_dir.join("node").exists() {
        let ca = ClusterCa::generate(&identity.cluster.name)?;
        ca.save(&pki_dir)?;
        let addresses = advertise_ip(&identity.advertise)
            .into_iter()
            .collect::<Vec<_>>();
        ca.issue_node(identity.id.0, CertRole::Voter, &addresses)?
            .save(&pki_dir.join("node"))?;
    }
    let credentials = NodeCredentials::load(&pki_dir.join("node"))?;
    let consensus = control_plane::open_consensus(&args.data_dir, &identity, credentials).await?;
    consensus.bootstrap_single_voter().await?;
    consensus.wait_until_leader(LEADER_TIMEOUT).await?;
    let existing = consensus.state().node(identity.id)?;
    let needs_registration = existing
        .as_ref()
        .is_none_or(|node| node.wireguard.is_none());
    if needs_registration {
        let capacity = detect_capacity()?;
        let wireguard_key = load_or_generate_key(&args.data_dir.join("keys")).await?;
        let wireguard = advertise_ip(&identity.advertise).map(|ip| WireGuardInfo {
            public_key: wireguard_key.public_key,
            endpoint: SocketAddr::new(ip, WIREGUARD_PORT),
        });
        let record = NodeRecord {
            id: identity.id,
            name: identity.name.clone(),
            role: NodeRole::Voter,
            endpoint: identity.advertise.clone(),
            subnet: Some(identity.subnet.clone()),
            runs_workloads: true,
            capacity,
            reserved: system_reserve(&capacity, &config.node.reserve),
            labels: config.node.labels.clone(),
            state: NodeState::Active,
            wireguard,
        };
        consensus
            .write(vec![Mutation::PutNode { node: record }])
            .await?;
    }
    consensus.shutdown().await?;
    println!(
        "initialized cluster {} on node {} ({}) in {}",
        identity.cluster.name,
        identity.name,
        identity.id,
        args.data_dir.display()
    );
    Ok(())
}

pub async fn run_agent(args: AgentArgs) -> anyhow::Result<()> {
    let config = load_config(args.config.as_deref())?;
    let identity = NodeIdentity::load(&args.data_dir)?;
    restrict_data_dir(&args.data_dir)?;
    let credentials = role_certified_credentials(&args.data_dir, &identity)?;
    let capacity = detect_capacity()?;
    let reserved = system_reserve(&capacity, &config.node.reserve);
    if let Err(error) = apply_workload_slice_limits(&capacity, &reserved).await {
        tracing::warn!(%error, "workload slice limits were not applied");
    }
    let gateway = subnet_gateway(&identity.subnet).context("node subnet must be an IPv4 CIDR")?;
    if let Err(error) = reset_stale_bridge(BRIDGE_NAME, gateway).await {
        tracing::warn!(%error, "could not check the container bridge address");
    }
    let host_resolv = std::fs::read_to_string(host_resolv_conf()).unwrap_or_default();
    if cluster_dns_label(&identity.cluster.name) != identity.cluster.name {
        tracing::info!(
            cluster = %identity.cluster.name,
            domain = %cluster_domain(&identity.cluster.name),
            "the cluster name is not a DNS label; DNS names use a sanitized one"
        );
    }
    let container_resolv =
        write_container_resolv_conf(&args.data_dir, gateway, &identity.cluster.name)?;
    let log_uri = match log_driver::ensure_binary_link() {
        Some(binary) => Some(log_driver::uri(&binary, &args.data_dir.join("logs"))),
        None => {
            tracing::warn!("maestro-log-driver link is missing; container logs go to plain files");
            None
        }
    };
    let network = CniNetwork::bridge(
        BRIDGE_NAME,
        &identity.subnet,
        cni_dirs(),
        &args.data_dir.join("cni"),
    );
    let runtime = Arc::new(
        ContainerdRuntime::connect(
            ContainerdSettings {
                socket: args.containerd_socket.clone(),
                namespace: CONTAINERD_NAMESPACE.to_string(),
                snapshotter: "overlayfs".to_string(),
                state_dir: args.data_dir.join("runtime"),
                resolv_conf: container_resolv,
                log_uri,
            },
            network,
        )
        .await?,
    );
    let ingress = IngressWriter::new(args.data_dir.join("traefik"), &config.ingress.ports);
    let tailscale = config.tailscale.as_ref().map(|tailscale| TailscaleNode {
        auth_key: tailscale.auth_key.clone(),
        cluster: identity.cluster.name.clone(),
        name_suffix: config
            .cluster
            .voters
            .iter()
            .position(|voter| grpc_address(voter) == identity.advertise)
            .map_or_else(|| identity.id.to_string(), |index| (index + 1).to_string()),
        serve_panel: identity.role == NodeRole::Voter,
        routes: std::iter::once(identity.subnet.clone())
            .chain(tailscale.advertise_routes.iter().cloned())
            .collect(),
        state_dir: args.data_dir.join("tailscale"),
        socket_dir: PathBuf::from(TAILSCALE_SOCKET_DIR),
    });
    if let Some(node) = &tailscale {
        std::fs::create_dir_all(&node.state_dir)?;
        std::fs::create_dir_all(&node.socket_dir)?;
        if node.serve_panel {
            write_panel_serve_config(&node.socket_dir, None)?;
        }
    }
    let system = SystemSupervisor::new(
        runtime.clone(),
        std::iter::once(traefik_container(
            ingress.directory(),
            &config.ingress.ports,
        ))
        .chain(tailscale.as_ref().map(tailscale_container))
        .collect(),
    );
    let dns_records = DnsRecords::default();
    let peer_clusters = PeerClusters::default();
    let dns_server = |records: &DnsRecords| {
        DnsServer::new(
            records.clone(),
            upstream_resolvers(&host_resolv),
            identity.cluster.name.clone(),
            peer_clusters.clone(),
        )
    };
    let dns = dns_server(&dns_records);
    let tailnet_dns = tailscale.as_ref().map(|_| dns_server(&dns_records));
    let wireguard_key = load_or_generate_key(&args.data_dir.join("keys")).await?;
    let mesh = MeshConfig {
        interface: WIREGUARD_INTERFACE.to_string(),
        listen_port: WIREGUARD_PORT,
        private_key_path: wireguard_key.private_key_path,
        local_subnet: identity.subnet.clone(),
        cluster_cidr: identity.cluster.cidr.clone(),
        bridge: BRIDGE_NAME.to_string(),
        peers: Vec::new(),
    };
    let board = StatusBoard::new();
    let (attachment, source) = Attachment::new(
        GrpcControlLink::new(credentials.clone()),
        identity.id,
        control_seeds(&identity, &config),
        board.clone(),
        ingress,
        dns_records.clone(),
        Some((WireGuardMesh::host(), mesh)),
    );
    let members = attachment.members();
    let fence = Fence::new(attachment.attached(), attachment.peer_addresses());
    let tunnel = TunnelConnectors::new(
        runtime.clone(),
        config
            .cloudflare
            .as_ref()
            .map_or("", |cloudflare| cloudflare.tunnel.token.as_str()),
        config
            .cloudflare
            .as_ref()
            .map_or(0, |cloudflare| cloudflare.tunnel.replicas),
        fence.subscribe(),
        config.ingress.ports.first().copied().unwrap_or(80),
    );
    let reconciler = Reconciler::new(
        runtime.clone(),
        Arc::new(FencedPlans::new(source, fence.subscribe())),
        board.clone(),
        ReconcilerSettings {
            volume_roots: config.volume_roots.iter().map(PathBuf::from).collect(),
            ..ReconcilerSettings::default()
        },
    )
    .with_image_fetcher(Arc::new(MeshImageFetcher::new(
        runtime.clone(),
        NodeClients::new(credentials.clone()),
    )));
    let health = HealthMonitor::new(board.clone(), reconciler.plans());
    let reconciler_plans = reconciler.plans();
    let system_ips = attachment.system_ips();
    let egress = EgressFirewall::new(
        HostCommandRunner,
        EgressPolicy {
            deny: config.egress.deny.clone(),
            allow: config.egress.allow.clone(),
            local_subnet: identity.subnet.clone(),
            cluster_cidr: identity.cluster.cidr.clone(),
            workload_interfaces: vec![BRIDGE_NAME.to_string(), WIREGUARD_INTERFACE.to_string()],
            ingress_ports: config.ingress.ports.clone(),
            discovery_port: DISCOVERY_PORT,
        },
        board.clone(),
        reconciler.plans(),
        attachment.node_addresses(),
        attachment.discovery().subscribe(),
    );

    let mut tasks = JoinSet::new();
    tasks.spawn(async move { reconciler.run().await.context("reconciler stopped") });
    tasks.spawn(async move {
        egress.run().await;
        Ok(())
    });
    tasks.spawn(async move {
        fence.run().await;
        Ok(())
    });
    tasks.spawn(async move {
        tunnel.run().await;
        Ok(())
    });
    tasks.spawn(async move {
        publish_replica_manifest(REPLICA_MANIFEST.into(), reconciler_plans).await;
        Ok(())
    });
    tasks.spawn(async move {
        serve_denied()
            .await
            .context("ingress deny responder stopped")
    });
    tasks.spawn(async move {
        health.run().await;
        Ok(())
    });
    tasks.spawn(async move {
        system.publishing_addresses(system_ips).run().await;
        Ok(())
    });
    tasks.spawn(async move {
        dns.run(SocketAddr::new(gateway, DNS_PORT)).await;
        Ok(())
    });
    if let Some(node) = tailscale.as_ref().filter(|node| node.serve_panel) {
        let socket = node.socket_dir.join(PANEL_SOCKET_FILE);
        tasks.spawn(async move { forward_panel(socket).await });
    }
    if let Some(tailnet_dns) = tailnet_dns {
        tasks.spawn(async move {
            tailnet_dns
                .run(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), DNS_PORT))
                .await;
            Ok(())
        });
        let discovery = TailnetDiscovery {
            socket_dir: PathBuf::from(TAILSCALE_SOCKET_DIR),
            cluster: identity.cluster.name.clone(),
            voters: config.cluster.voters.len(),
            serve_panel: tailscale.as_ref().is_some_and(|node| node.serve_panel),
            peers: peer_clusters,
            records: dns_records,
        };
        tasks.spawn(async move {
            discover_tailnet(discovery).await;
            Ok(())
        });
    }
    let discovery = attachment.discovery();
    let discovery_board = board.clone();
    tasks.spawn(async move { serve_discovery(gateway, discovery, discovery_board).await });
    let telemetry_failing = attachment.telemetry_failing();
    let telemetry_socket = args.telemetry_socket.clone();
    tasks.spawn(async move {
        watch_telemetry(telemetry_socket, telemetry_failing).await;
        Ok(())
    });
    tasks.spawn(async move {
        attachment.run().await;
        Ok(())
    });
    let grpc_listen = match args.grpc_listen {
        Some(listen) => listen,
        None => identity
            .advertise
            .parse()
            .context("--grpc-listen is required when the advertise address is not IP:port")?,
    };
    let consensus = match identity.role {
        NodeRole::Voter => {
            let settings = ControlPlaneSettings {
                data_dir: args.data_dir.clone(),
                identity: identity.clone(),
                credentials,
                config,
                grpc_listen,
                api_listen: args.listen,
                api_socket: args.api_socket.clone(),
                telemetry_socket: args.telemetry_socket.clone(),
                admin_source: args.admin_source.clone(),
            };
            Some(control_plane::spawn(&mut tasks, settings, runtime).await?)
        }
        NodeRole::Worker => {
            let node_grpc = tonic::transport::Server::builder()
                .tls_config(credentials.server_tls())?
                .add_service(NodeServer::new(
                    NodeService::new(
                        args.telemetry_socket.clone(),
                        None,
                        runtime.clone(),
                        args.data_dir.clone(),
                    )
                    .with_members(members),
                ))
                .serve(grpc_listen);
            tasks.spawn(async move { node_grpc.await.context("node gRPC server stopped") });
            let local_api = local_router(board, args.telemetry_socket.clone());
            let socket_listener = bind_api_socket(&args.api_socket)?;
            tasks.spawn(async move {
                axum::serve(socket_listener, local_api)
                    .await
                    .context("local API socket stopped")
            });
            None
        }
    };
    tracing::info!(node = %identity.name, role = ?identity.role, subnet = %identity.subnet, "maestro node started");

    let outcome = tokio::select! {
        finished = tasks.join_next() => match finished {
            Some(Ok(result)) => result,
            Some(Err(error)) => Err(error.into()),
            None => Ok(()),
        },
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("shutting down");
            Ok(())
        }
    };
    tasks.abort_all();
    if let Some(consensus) = consensus {
        consensus.shutdown().await?;
    }
    outcome
}

pub async fn proxy_logs(
    axum::extract::State(socket): axum::extract::State<Arc<PathBuf>>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let path = format!("/logs?{}", query.unwrap_or_default());
    match unix_http::get(&socket, &path).await {
        Ok((status, body)) => (
            status,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response(),
        Err(error) => (
            axum::http::StatusCode::BAD_GATEWAY,
            axum::Json(serde_json::json!({ "error": format!("telemetry unavailable: {error}") })),
        )
            .into_response(),
    }
}

pub fn create_token(config: Option<&str>, subject: &str, ttl_secs: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        ttl_secs <= MAX_TOKEN_TTL.as_secs(),
        "API tokens can live at most 90 days"
    );
    let secret = match config {
        Some(config) => load_config(Some(config))?.jwt_secret_key()?.to_string(),
        None => contexts::jwt_secret()?,
    };
    let auth = ApiAuth::new(secret.as_bytes());
    println!("{}", auth.issue(subject, Duration::from_secs(ttl_secs)));
    Ok(())
}

pub fn bind_api_socket(path: &Path) -> anyhow::Result<tokio::net::UnixListener> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error)?,
        _ => {}
    }
    tokio::net::UnixListener::bind(path)
        .with_context(|| format!("failed to bind API socket {}", path.display()))
}

fn local_router(board: StatusBoard, telemetry_socket: PathBuf) -> axum::Router {
    axum::Router::new()
        .route(
            "/api/health",
            axum::routing::get(|| async { axum::Json(serde_json::json!({ "status": "ok" })) }),
        )
        .route(
            "/api/replicas",
            axum::routing::get(move || {
                let board = board.clone();
                async move { axum::Json(board.snapshot()) }
            }),
        )
        .route(
            "/api/disks",
            axum::routing::get(crate::node_service::local_disks),
        )
        .merge(
            axum::Router::new()
                .route("/api/logs", axum::routing::get(proxy_logs))
                .with_state(Arc::new(telemetry_socket)),
        )
}

pub fn load_config(source: Option<&str>) -> anyhow::Result<ClusterConfig> {
    match source {
        Some(source) => Ok(ClusterConfig::load_with(
            source,
            &crate::secret_sources::read_config_source,
        )?),
        None => Ok(ClusterConfig::default()),
    }
}

fn restrict_data_dir(data_dir: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(data_dir, std::fs::Permissions::from_mode(0o700))
        .with_context(|| format!("failed to restrict {}", data_dir.display()))
}

fn role_certified_credentials(
    data_dir: &Path,
    identity: &NodeIdentity,
) -> anyhow::Result<NodeCredentials> {
    let pki_dir = data_dir.join("pki");
    let credentials = NodeCredentials::load(&pki_dir.join("node"))?;
    let missing_role = credentials
        .identity()
        .is_some_and(|peer| peer.role.is_none());
    match (missing_role, pki_dir.join("ca.key").exists()) {
        (true, true) => {
            let addresses = advertise_ip(&identity.advertise)
                .into_iter()
                .collect::<Vec<_>>();
            ClusterCa::load(&pki_dir)?
                .issue_node(identity.id.0, CertRole::Voter, &addresses)?
                .save(&pki_dir.join("node"))?;
            tracing::info!("reissued this voter's certificate with its role");
            Ok(NodeCredentials::load(&pki_dir.join("node"))?)
        }
        _ => Ok(credentials),
    }
}

fn advertise_ip(advertise: &str) -> Option<IpAddr> {
    advertise
        .parse::<SocketAddr>()
        .map(|address| address.ip())
        .ok()
}

fn cni_dirs() -> Vec<PathBuf> {
    match std::env::var_os("CNI_PATH") {
        Some(paths) => std::env::split_paths(&paths).collect(),
        None => DEFAULT_CNI_DIRS.iter().map(PathBuf::from).collect(),
    }
}

fn write_container_resolv_conf(
    data_dir: &Path,
    gateway: IpAddr,
    cluster: &str,
) -> anyhow::Result<PathBuf> {
    let path = data_dir.join("resolv.conf");
    std::fs::write(
        &path,
        format!("nameserver {gateway}\nsearch {}\n", cluster_domain(cluster)),
    )?;
    Ok(path)
}

fn host_resolv_conf() -> PathBuf {
    let resolved = PathBuf::from("/run/systemd/resolve/resolv.conf");
    match resolved.exists() {
        true => resolved,
        false => PathBuf::from("/etc/resolv.conf"),
    }
}

async fn forward_panel(socket: PathBuf) -> anyhow::Result<()> {
    if socket.exists() {
        std::fs::remove_file(&socket)?;
    }
    let listener = tokio::net::UnixListener::bind(&socket)
        .with_context(|| format!("failed to bind {}", socket.display()))?;
    loop {
        let (mut client, _) = listener.accept().await?;
        tokio::spawn(async move {
            match tokio::net::TcpStream::connect((Ipv4Addr::LOCALHOST, ADMIN_PORT)).await {
                Ok(mut panel) => {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut panel).await;
                }
                Err(error) => tracing::debug!(%error, "admin UI is not reachable"),
            }
        });
    }
}

async fn watch_telemetry(socket: PathBuf, failing: Arc<AtomicBool>) {
    let first_check = tokio::time::Instant::now() + TELEMETRY_CHECK_INTERVAL;
    let mut ticker = tokio::time::interval_at(first_check, TELEMETRY_CHECK_INTERVAL);
    loop {
        ticker.tick().await;
        let healthy =
            tokio::time::timeout(TELEMETRY_CHECK_TIMEOUT, unix_http::get(&socket, "/health"))
                .await
                .is_ok_and(|reply| reply.is_ok_and(|(status, _)| status.is_success()));
        match (healthy, failing.swap(!healthy, Ordering::Relaxed)) {
            (false, false) => {
                tracing::warn!("telemetry cannot store logs; reporting the node as failing")
            }
            (true, true) => tracing::info!("telemetry recovered"),
            _ => {}
        }
    }
}

fn control_seeds(identity: &NodeIdentity, config: &ClusterConfig) -> Vec<String> {
    let listed = config
        .cluster
        .voters
        .iter()
        .map(|voter| grpc_address(voter));
    identity
        .control_seeds()
        .into_iter()
        .chain(listed)
        .fold(Vec::new(), |mut seeds, seed| {
            if !seeds.contains(&seed) {
                seeds.push(seed);
            }
            seeds
        })
}
