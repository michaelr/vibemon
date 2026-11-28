//! Restart recovery keeps the disk of a running sandbox whose VMM is gone (no
//! VM needed): it becomes a disk-only pause (`paused/<id>/rootfs.img` plus the
//! commit marker, no snapshot) that a resume cold-boots; one without a disk
//! ends; an explicit kill still deletes everything.

use std::{
	path::{Path, PathBuf},
	sync::Arc,
	time::Duration,
};

use vmon_cluster::NodeId;
use vmon_node::{
	api::{NetworkPolicy, SandboxState},
	build::{BuildConfig, Builder},
	egress::{Egress, EgressConfig},
	net::{NetManager, NetMode},
	sandbox::{ManagerConfig, SandboxManager, SandboxMeta, SandboxPaths, now_ms},
	vm::{VmRuntime, VmRuntimeConfig, VmmIsolation},
	volumes::VolumeStore,
};

const ID: &str = "ilostvmmsandbox00001";

async fn manager(data: &Path) -> Arc<SandboxManager> {
	let run_dir = PathBuf::from(format!("/tmp/vmon-lost-{}", std::process::id()));
	std::fs::create_dir_all(&run_dir).unwrap();
	let net = NetManager::new(NetMode::Auto, "172.20.0.0/16", None).unwrap();
	let vms = VmRuntime::new(VmRuntimeConfig {
		vmon_bin: PathBuf::from("/nonexistent/vmon"),
		run_dir: run_dir.clone(),
		boot_concurrency: 1,
		isolation: VmmIsolation::Default,
		net,
	})
	.unwrap();
	let egress = Egress::start(EgressConfig {
		data_dir:       data.to_owned(),
		internal_allow: Vec::new(),
		proxy_port:     0,
	})
	.await
	.unwrap();
	let builder = Builder::new(
		BuildConfig {
			data_dir:        data.to_owned(),
			node_id:         NodeId(7),
			arch:            vmon_node::assets::host_arch().to_owned(),
			backend:         vmon_node::host::backend().into(),
			cpu_baseline:    "test".into(),
			envd_version:    "0".into(),
			kernel:          PathBuf::from("/nonexistent/kernel"),
			agent_binary:    PathBuf::from("/nonexistent/agent"),
			max_parallel:    1,
			step_cache_mb:   1,
			secret:          "secret".into(),
			http:            reqwest::Client::new(),
			registry_mirror: None,
			object_store:    None,
		},
		vms.clone(),
	)
	.unwrap();
	SandboxManager::new(
		ManagerConfig {
			data_dir: data.to_owned(),
			arch: vmon_node::assets::host_arch().to_owned(),
			kernel: PathBuf::from("/nonexistent/kernel"),
			envd_version: "0".into(),
			run_dir,
			object_store: None,
			lazy_resume: false,
			s3_mounts_allow_private: false,
			gpus: Arc::new(vmon_node::gpu::GpuPool::empty()),
		},
		vms,
		builder,
		egress,
		VolumeStore::new(data.join("volumes")).unwrap(),
		None,
	)
	.unwrap()
}

fn load(paths: &SandboxPaths) -> SandboxMeta {
	serde_json::from_slice(&std::fs::read(paths.meta()).unwrap()).unwrap()
}

/// A sandbox the previous node process left `running` with this VMM pid.
fn running_sandbox(data: &Path, disk: bool, pid: Option<u32>) -> SandboxPaths {
	let paths = SandboxPaths::new(data, ID);
	std::fs::create_dir_all(&paths.dir).unwrap();
	if disk {
		std::fs::write(paths.rootfs(), b"guest disk").unwrap();
	}
	std::fs::write(paths.dir.join("net-policy.json"), b"{}").unwrap();
	let meta = SandboxMeta {
		sandbox_id: ID.into(),
		team_id: "team".into(),
		template_id: "tpl".into(),
		build_id: "build".into(),
		state: SandboxState::Running,
		vcpus: 1,
		memory_mb: 256,
		disk_mb: 512,
		started_at_ms: now_ms(),
		end_at_ms: now_ms() + 600_000,
		envd_version: "0".into(),
		envd_access_token: "token".into(),
		network: NetworkPolicy::default(),
		volume_mounts: Vec::new(),
		pid,
		tap: None,
		ended_at_ms: None,
		gpus: Vec::new(),
	};
	std::fs::write(paths.meta(), serde_json::to_vec(&meta).unwrap()).unwrap();
	paths
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandbox_whose_vmm_is_gone_is_kept_paused_on_its_disk() {
	let data = tempfile::tempdir().unwrap();
	let paths = running_sandbox(data.path(), true, Some(4_000_000));
	let manager = manager(data.path()).await;
	manager.recover().await;

	let info = manager.get(ID).unwrap();
	assert_eq!(info.state, SandboxState::Paused);
	assert_eq!(std::fs::read(paths.paused_rootfs()).unwrap(), b"guest disk");
	assert!(paths.paused_resumable(), "committed, so a resume (and a restart) keeps it");
	assert!(!paths.paused_snapshot().exists(), "disk only: a resume cold-boots");
	assert!(!paths.rootfs().exists());
	let saved = load(&paths);
	assert_eq!(saved.state, SandboxState::Paused);
	assert_eq!((saved.pid, saved.ended_at_ms), (None, None));
	assert_eq!(saved.team_id, "team");
	assert_eq!(saved.end_at_ms, info.end_at_ms);

	// Another restart keeps it too.
	let restarted = self::manager(data.path()).await;
	restarted.recover().await;
	assert_eq!(restarted.get(ID).unwrap().state, SandboxState::Paused);

	// An explicit kill still deletes the disk and the paused state.
	restarted.kill(ID).await.unwrap();
	for _ in 0..100 {
		if !paths.paused.exists() {
			break;
		}
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	assert!(!paths.paused.exists());
	assert!(!paths.rootfs().exists());
	assert!(restarted.get(ID).is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sandbox_without_a_disk_ends() {
	let data = tempfile::tempdir().unwrap();
	let paths = running_sandbox(data.path(), false, None);
	let manager = manager(data.path()).await;
	manager.recover().await;
	assert!(manager.get(ID).is_err());
	assert!(!paths.paused.exists());
	let saved = load(&paths);
	assert!(saved.ended_at_ms.is_some());
}
