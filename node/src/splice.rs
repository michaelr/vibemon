//! Byte splice between a host client and a guest connection that does not
//! wait forever on a client left open after the guest closed.

use std::{io, time::Duration};

use tokio::{
	io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
	sync::oneshot,
};
pub use vmon_agent::proto::HALF_CLOSE_IDLE;

/// Copies both ways between `client` and `guest`, giving up on a client left
/// idle after the guest closed.
///
/// Reads up to `chunk` bytes at a time, like
/// `tokio::io::copy_bidirectional_with_sizes`, but once `guest` reached EOF
/// the client→guest direction ends with `TimedOut` when the client sends
/// nothing for `idle` ([`HALF_CLOSE_IDLE`]). A client that never closes after
/// the guest did (a browser holding a WebSocket the guest server ended) would
/// otherwise hold the guest connection, and the agent's socket and thread
/// behind it, forever. Returns the bytes copied (client→guest, guest→client).
pub async fn splice<C, G>(
	client: C,
	guest: G,
	chunk: usize,
	idle: Duration,
) -> io::Result<(u64, u64)>
where
	C: AsyncRead + AsyncWrite,
	G: AsyncRead + AsyncWrite,
{
	let (client_read, mut client_write) = tokio::io::split(client);
	let (guest_read, mut guest_write) = tokio::io::split(guest);
	let (guest_closed, mut guest_closed_rx) = oneshot::channel::<()>();
	let down = async move {
		let mut guest_read = BufReader::with_capacity(chunk, guest_read);
		let copied = tokio::io::copy_buf(&mut guest_read, &mut client_write).await?;
		client_write.shutdown().await?;
		let _ = guest_closed.send(());
		Ok::<_, io::Error>(copied)
	};
	let up = async move {
		let mut client_read = client_read;
		let mut buf = vec![0u8; chunk];
		let mut copied = 0u64;
		let mut guest_eof = false;
		loop {
			let read = client_read.read(&mut buf);
			let n = if guest_eof {
				tokio::time::timeout(idle, read).await.map_err(|_| {
					io::Error::new(io::ErrorKind::TimedOut, "guest closed and the client stayed idle")
				})??
			} else {
				tokio::select! {
					read = read => read?,
					_ = &mut guest_closed_rx => {
						guest_eof = true;
						continue;
					},
				}
			};
			if n == 0 {
				guest_write.shutdown().await?;
				return Ok::<_, io::Error>(copied);
			}
			guest_write.write_all(&buf[..n]).await?;
			copied += n as u64;
		}
	};
	tokio::try_join!(up, down)
}

#[cfg(test)]
mod tests {
	use tokio::io::duplex;

	use super::*;

	const IDLE: Duration = Duration::from_secs(60);

	#[tokio::test(start_paused = true)]
	async fn client_left_open_after_guest_eof_ends_after_idle() {
		let (client, mut client_peer) = duplex(1024);
		let (guest, mut guest_peer) = duplex(1024);
		let splice = tokio::spawn(splice(client, guest, 1024, IDLE));

		guest_peer.write_all(b"bye").await.unwrap();
		guest_peer.shutdown().await.unwrap();
		let mut got = Vec::new();
		client_peer.read_to_end(&mut got).await.unwrap();
		assert_eq!(got, b"bye");

		// The client keeps talking past the limit, in shorter gaps.
		for _ in 0..3 {
			tokio::time::sleep(IDLE / 2).await;
			client_peer.write_all(b"ping").await.unwrap();
			let mut ping = [0u8; 4];
			guest_peer.read_exact(&mut ping).await.unwrap();
			assert_eq!(&ping, b"ping");
		}
		assert!(!splice.is_finished());

		// Then it goes quiet without closing.
		let error = splice
			.await
			.unwrap()
			.expect_err("idle client must end the splice");
		assert_eq!(error.kind(), io::ErrorKind::TimedOut);
		assert_eq!(guest_peer.read(&mut [0u8; 1]).await.unwrap(), 0, "guest side released");
		drop(client_peer);
	}

	#[tokio::test(start_paused = true)]
	async fn client_half_close_waits_for_the_guest_without_limit() {
		let (client, mut client_peer) = duplex(1024);
		let (guest, mut guest_peer) = duplex(1024);
		let splice = tokio::spawn(splice(client, guest, 1024, IDLE));

		client_peer.write_all(b"request").await.unwrap();
		client_peer.shutdown().await.unwrap();
		let mut request = Vec::new();
		guest_peer.read_to_end(&mut request).await.unwrap();
		assert_eq!(request, b"request");

		// A guest answering long after the client's half-close is not cut off.
		tokio::time::sleep(IDLE * 5).await;
		guest_peer.write_all(b"response").await.unwrap();
		guest_peer.shutdown().await.unwrap();
		let mut response = Vec::new();
		client_peer.read_to_end(&mut response).await.unwrap();
		assert_eq!(response, b"response");
		assert_eq!(splice.await.unwrap().unwrap(), (7, 8));
	}
}
