//! Tunnels whose guest server closes first while the host never closes its
//! side must give back their sockets and threads (`proto::HALF_CLOSE_IDLE`).
//!
//! Its own test binary: it counts the whole process's fds and threads.

use std::{
	io,
	net::TcpListener,
	sync::{Arc, Condvar, Mutex},
	thread,
	time::{Duration, Instant},
};

use vmon_agent::{
	proto::{self, Frame},
	tunnel::{ConnectRequest, FrameSink, Tunnels},
};

const STREAMS: u32 = 50;
const IDLE: Duration = Duration::from_millis(300);

/// Host side that records frames and never answers them.
#[derive(Default)]
struct Host {
	frames: Mutex<Vec<Frame>>,
	cv:     Condvar,
}

impl FrameSink for Host {
	fn send(&self, ty: u8, id: u32, payload: &[u8]) -> io::Result<()> {
		self
			.frames
			.lock()
			.unwrap()
			.push(Frame { ty, id, payload: payload.to_vec() });
		self.cv.notify_all();
		Ok(())
	}
}

impl Host {
	fn wait_until(&self, what: &str, done: impl Fn(&[Frame]) -> bool) {
		let deadline = Instant::now() + Duration::from_secs(10);
		let mut frames = self.frames.lock().unwrap();
		while !done(&frames) {
			let left = deadline.saturating_duration_since(Instant::now());
			assert!(!left.is_zero(), "timed out waiting for {what}");
			frames = self.cv.wait_timeout(frames, left).unwrap().0;
		}
	}

	fn count(frames: &[Frame], ty: u8, payload: &[u8]) -> usize {
		frames
			.iter()
			.filter(|f| f.ty == ty && f.payload == payload)
			.count()
	}
}

fn open_fds() -> usize {
	std::fs::read_dir("/dev/fd").unwrap().count()
}

#[cfg(target_os = "linux")]
fn threads() -> usize {
	let status = std::fs::read_to_string("/proc/self/status").unwrap();
	status
		.lines()
		.find_map(|line| line.strip_prefix("Threads:"))
		.unwrap()
		.trim()
		.parse()
		.unwrap()
}

#[cfg(target_os = "macos")]
fn threads() -> usize {
	// SAFETY: `proc_taskinfo` is plain integers; all-zero is a valid value.
	let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
	let size = libc::c_int::try_from(size_of::<libc::proc_taskinfo>()).unwrap();
	// SAFETY: `info` is a writable `proc_taskinfo` of `size` bytes.
	let n = unsafe {
		libc::proc_pidinfo(libc::getpid(), libc::PROC_PIDTASKINFO, 0, (&raw mut info).cast(), size)
	};
	assert_eq!(n, size, "proc_pidinfo");
	usize::try_from(info.pti_threadnum).unwrap()
}

/// Polls until the process is back at `fds` and `threads`, or fails.
fn wait_for_baseline(fds: usize, threads_before: usize) {
	let deadline = Instant::now() + Duration::from_secs(5);
	loop {
		let (now_fds, now_threads) = (open_fds(), threads());
		if now_fds == fds && now_threads == threads_before {
			return;
		}
		assert!(
			Instant::now() < deadline,
			"fds {now_fds} (before {fds}), threads {now_threads} (before {threads_before})"
		);
		thread::sleep(Duration::from_millis(20));
	}
}

#[test]
fn guest_closed_streams_release_fds_and_threads_while_the_host_stays_open() {
	let listener = TcpListener::bind("127.0.0.1:0").unwrap();
	let port = listener.local_addr().unwrap().port();
	let host = Arc::new(Host::default());
	let tunnels = Tunnels::with_half_close_idle(host.clone(), IDLE);
	let (fds, threads_before) = (open_fds(), threads());

	for id in 1..=STREAMS {
		tunnels.open(id, ConnectRequest {
			host: "127.0.0.1".into(),
			port,
			window: proto::TUNNEL_WINDOW,
		});
		// The guest server answers nothing and closes first.
		drop(listener.accept().unwrap());
	}
	let streams = STREAMS as usize;
	host.wait_until("every guest EOF reported as a half-close", |f| {
		Host::count(f, proto::FRAME_CLOSE, b"") == streams
	});
	assert_eq!(tunnels.len(), streams, "half-closed streams wait for the host");
	assert!(
		threads() >= threads_before + streams,
		"a writer thread per stream until the idle limit"
	);

	host.wait_until("every stream aborted after the idle limit", |f| {
		Host::count(f, proto::FRAME_CLOSE, b"guest closed; host idle") == streams
	});
	assert!(tunnels.is_empty());
	wait_for_baseline(fds, threads_before);
}
