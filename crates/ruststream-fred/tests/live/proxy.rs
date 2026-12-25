//! A TCP proxy in front of the plain server, for the tests that take a connection away.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{AbortHandle, JoinHandle};

/// Forwards every connection to the server behind it until the test cuts it.
pub(crate) struct Proxy {
    address: SocketAddr,
    links: Arc<Links>,
    accepting: JoinHandle<()>,
}

#[derive(Default)]
struct Links {
    /// One per accepted connection, in the order they were accepted.
    open: Mutex<Vec<AbortHandle>>,
    refusing: AtomicBool,
}

impl Proxy {
    /// A proxy in front of the server `url` names, a plain `redis://host:port` one.
    pub(crate) async fn start(url: &str) -> Self {
        let upstream = url
            .trim_start_matches("redis://")
            .trim_end_matches('/')
            .to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let links = Arc::new(Links::default());
        let accepted = Arc::clone(&links);
        let accepting = tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                if accepted.refusing.load(Ordering::SeqCst) {
                    continue;
                }
                let upstream = upstream.clone();
                let link = tokio::spawn(async move {
                    let mut server = TcpStream::connect(upstream).await.expect("upstream");
                    let _ = copy_bidirectional(&mut client, &mut server).await;
                });
                accepted
                    .open
                    .lock()
                    .expect("proxy links")
                    .push(link.abort_handle());
            }
        });
        Self {
            address,
            links,
            accepting,
        }
    }

    /// The URL of the server as seen through the proxy.
    pub(crate) fn url(&self) -> String {
        format!("redis://{}", self.address)
    }

    /// Closes the connection accepted `nth`, counted from zero, and every new one from now on.
    pub(crate) fn cut(&self, nth: usize) {
        self.links.refusing.store(true, Ordering::SeqCst);
        self.links.open.lock().expect("proxy links")[nth].abort();
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accepting.abort();
        for link in self.links.open.lock().expect("proxy links").iter() {
            link.abort();
        }
    }
}
