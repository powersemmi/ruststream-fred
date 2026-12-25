//! A TCP proxy in front of the plain server, for the tests that take a connection away.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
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
    /// While set, what either side sends waits in the proxy.
    stalled: watch::Sender<bool>,
    /// While set, a script waits in the proxy, and what follows it on its connection with it.
    stalled_scripts: watch::Sender<bool>,
    /// How many scripts clients sent through.
    scripts: Arc<AtomicUsize>,
    /// The command whose replies wait in the proxy, if any.
    held_replies: watch::Sender<Option<&'static str>>,
}

/// What a connection sent last, which is what a reply on it answers.
type Request = Arc<Mutex<Vec<u8>>>;

/// What a direction notes or waits for besides the stalls.
enum Direction {
    Requests(Request),
    Replies(Request, watch::Receiver<Option<&'static str>>),
}

impl Direction {
    /// Notes a request, or holds a reply to a held command.
    async fn pass(&mut self, chunk: &[u8]) -> bool {
        match self {
            Self::Requests(last) => {
                chunk.clone_into(&mut last.lock().expect("last request"));
                true
            }
            Self::Replies(last, held) => held
                .wait_for(|held| {
                    held.is_none_or(|command| {
                        !last
                            .lock()
                            .expect("last request")
                            .windows(command.len())
                            .any(|word| word == command.as_bytes())
                    })
                })
                .await
                .is_ok(),
        }
    }
}

/// Forwards one direction, holding what arrives while the proxy is stalled.
async fn pipe(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut stalled: watch::Receiver<bool>,
    mut stalled_scripts: watch::Receiver<bool>,
    scripts: Arc<AtomicUsize>,
    mut direction: Direction,
) {
    let mut buffer = [0; 4096];
    while let Ok(read @ 1..) = from.read(&mut buffer).await {
        let sent = buffer[..read]
            .windows(b"EVALSHA\r\n".len())
            .filter(|word| word == b"EVALSHA\r\n")
            .count();
        scripts.fetch_add(sent, Ordering::SeqCst);
        if !direction.pass(&buffer[..read]).await
            || (sent > 0 && stalled_scripts.wait_for(|stalled| !stalled).await.is_err())
            || stalled.wait_for(|stalled| !stalled).await.is_err()
            || to.write_all(&buffer[..read]).await.is_err()
        {
            return;
        }
    }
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
            while let Ok((client, _)) = listener.accept().await {
                if accepted.refusing.load(Ordering::SeqCst) {
                    continue;
                }
                let upstream = upstream.clone();
                let stalled = accepted.stalled.subscribe();
                let stalled_scripts = accepted.stalled_scripts.subscribe();
                let scripts = Arc::clone(&accepted.scripts);
                let last = Request::default();
                let held = accepted.held_replies.subscribe();
                let requests = Direction::Requests(Arc::clone(&last));
                let replies = Direction::Replies(last, held);
                let link = tokio::spawn(async move {
                    let server = TcpStream::connect(upstream).await.expect("upstream");
                    let (client_in, client_out) = client.into_split();
                    let (server_in, server_out) = server.into_split();
                    tokio::select! {
                        () = pipe(client_in, server_out, stalled.clone(), stalled_scripts.clone(), scripts, requests) => {}
                        () = pipe(server_in, client_out, stalled, stalled_scripts, Arc::default(), replies) => {}
                    }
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

    /// The `EVALSHA` commands sent through so far.
    pub(crate) fn scripts(&self) -> usize {
        self.links.scripts.load(Ordering::SeqCst)
    }

    /// Holds back everything on the way in either direction, or lets it through again.
    pub(crate) fn stall(&self, stalled: bool) {
        self.links.stalled.send_replace(stalled);
    }

    /// Holds back the scripts on their way, or lets them through again.
    pub(crate) fn stall_scripts(&self, stalled: bool) {
        self.links.stalled_scripts.send_replace(stalled);
    }

    /// Holds back the replies of every connection whose last request names `command`, or lets
    /// them through again. The request itself reaches the server, which answers it.
    pub(crate) fn hold_replies(&self, command: Option<&'static str>) {
        self.links.held_replies.send_replace(command);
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
