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
    /// One per accepted connection, in the order they were accepted, with what it sent last.
    open: Mutex<Vec<(AbortHandle, Request)>>,
    refusing: AtomicBool,
    /// While set, what either side sends waits in the proxy.
    stalled: watch::Sender<bool>,
    /// While set, that command waits in the proxy, and what follows it on its connection with it.
    stalled_command: watch::Sender<Option<&'static str>>,
    /// While set, the first connection that sends that command waits in the proxy, and no other.
    stalled_once: Arc<watch::Sender<Option<Once>>>,
    /// How many of each [`COUNTED`] command clients sent through.
    sent: Arc<Sent>,
    /// How many replies came back for each [`COUNTED`] command.
    answered: Sent,
    /// The command whose replies wait in the proxy, if any.
    held_replies: watch::Sender<Option<&'static str>>,
    /// The command whose next reply is the last thing its connection carries, if any.
    last_reply: Mutex<Option<&'static str>>,
    /// The command whose next requests end their connections instead of passing, and how many.
    last_request: Mutex<Option<(&'static str, usize)>>,
}

/// A command held back on one connection only.
#[derive(Clone, Copy)]
struct Once {
    command: &'static str,
    /// How many of them still pass before one is held.
    passes: usize,
    taken: bool,
}

/// The commands a test can count and hold back.
const COUNTED: [&str; 8] = [
    "EVALSHA", "XPENDING", "XCLAIM", "ZREM", "QUIT", "INCR", "LT", "ZSCAN",
];

type Sent = [AtomicUsize; COUNTED.len()];

fn counted(command: &str) -> usize {
    COUNTED
        .iter()
        .position(|name| *name == command)
        .unwrap_or_else(|| panic!("the proxy does not count {command}"))
}

/// Finds the [`COUNTED`] commands in the requests of one connection, a name cut by two reads too.
struct Commands {
    /// The end of the last read, too short to hold a name of its own.
    tail: Vec<u8>,
    sent: Arc<Sent>,
    stalled: watch::Receiver<Option<&'static str>>,
    stalled_once: Arc<watch::Sender<Option<Once>>>,
}

impl Commands {
    /// Counts the commands `chunk` ends, and waits while one of them is held back.
    async fn pass(&mut self, chunk: &[u8]) -> bool {
        let seen = self.tail.len();
        self.tail.extend_from_slice(chunk);
        let found: [usize; COUNTED.len()] = std::array::from_fn(|command| {
            let word = format!("{}\r\n", COUNTED[command]).into_bytes();
            self.tail
                .windows(word.len())
                .enumerate()
                .filter(|&(at, part)| at + word.len() > seen && part == word)
                .count()
        });
        for (sent, found) in self.sent.iter().zip(found) {
            sent.fetch_add(found, Ordering::SeqCst);
        }
        let keep = COUNTED.iter().map(|name| name.len() + 1).max().unwrap_or(0);
        self.tail.drain(..self.tail.len().saturating_sub(keep));
        let first = self.stalled_once.send_if_modified(|once| match once {
            Some(once) if !once.taken => {
                let found = found[counted(once.command)];
                once.taken = found > once.passes;
                once.passes = once.passes.saturating_sub(found);
                once.taken
            }
            _ => false,
        });
        if first {
            let mut released = self.stalled_once.subscribe();
            if released.wait_for(Option::is_none).await.is_err() {
                return false;
            }
        }
        self.stalled
            .wait_for(|stalled| stalled.is_none_or(|command| found[counted(command)] == 0))
            .await
            .is_ok()
    }
}

/// What a connection sent last, which is what a reply on it answers.
type Request = Arc<Mutex<Vec<u8>>>;

fn names(last: &Request, command: &str) -> bool {
    last.lock()
        .expect("last request")
        .windows(command.len())
        .any(|word| word == command.as_bytes())
}

/// What a direction notes or waits for besides the stalls.
enum Direction {
    Requests(Request, Commands, Arc<Links>),
    Replies(Request, watch::Receiver<Option<&'static str>>, Arc<Links>),
}

impl Direction {
    /// Notes a request, holding a held command, or holds a reply to a held command. `false` ends
    /// the connection with `chunk` not forwarded.
    async fn pass(&mut self, chunk: &[u8]) -> bool {
        match self {
            Self::Requests(last, commands, links) => {
                chunk.clone_into(&mut last.lock().expect("last request"));
                commands.pass(chunk).await && !links.cuts(last)
            }
            Self::Replies(last, held, links) => {
                for (answered, command) in links.answered.iter().zip(COUNTED) {
                    if names(last, command) {
                        answered.fetch_add(1, Ordering::SeqCst);
                    }
                }
                held.wait_for(|held| held.is_none_or(|command| !names(last, command)))
                    .await
                    .is_ok()
            }
        }
    }

    /// Whether the connection ends with the chunk just forwarded; new ones are then refused.
    fn ends(&self) -> bool {
        let Self::Replies(last, _, links) = self else {
            return false;
        };
        let ends = links
            .last_reply
            .lock()
            .expect("last reply")
            .take_if(|command| names(last, command))
            .is_some();
        if ends {
            links.refusing.store(true, Ordering::SeqCst);
        }
        ends
    }
}

impl Links {
    /// Whether `request` is the one to end its connection on; new ones are then refused.
    fn cuts(&self, request: &Request) -> bool {
        let mut last = self.last_request.lock().expect("last request command");
        let Some((command, left)) = *last else {
            return false;
        };
        if !names(request, command) {
            return false;
        }
        *last = (left > 1).then(|| (command, left - 1));
        drop(last);
        self.refusing.store(true, Ordering::SeqCst);
        true
    }
}

/// Forwards one direction, holding what arrives while the proxy is stalled.
async fn pipe(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut stalled: watch::Receiver<bool>,
    mut direction: Direction,
) {
    let mut buffer = [0; 4096];
    while let Ok(read @ 1..) = from.read(&mut buffer).await {
        if !direction.pass(&buffer[..read]).await
            || stalled.wait_for(|stalled| !stalled).await.is_err()
            || to.write_all(&buffer[..read]).await.is_err()
            || direction.ends()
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
                let commands = Commands {
                    tail: Vec::new(),
                    sent: Arc::clone(&accepted.sent),
                    stalled: accepted.stalled_command.subscribe(),
                    stalled_once: Arc::clone(&accepted.stalled_once),
                };
                let last = Request::default();
                let held = accepted.held_replies.subscribe();
                let requests =
                    Direction::Requests(Arc::clone(&last), commands, Arc::clone(&accepted));
                let replies = Direction::Replies(Arc::clone(&last), held, Arc::clone(&accepted));
                let link = tokio::spawn(async move {
                    let server = TcpStream::connect(upstream).await.expect("upstream");
                    let (client_in, client_out) = client.into_split();
                    let (server_in, server_out) = server.into_split();
                    tokio::select! {
                        () = pipe(client_in, server_out, stalled.clone(), requests) => {}
                        () = pipe(server_in, client_out, stalled, replies) => {}
                    }
                });
                accepted
                    .open
                    .lock()
                    .expect("proxy links")
                    .push((link.abort_handle(), last));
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

    /// How many `command`s were sent through so far.
    pub(crate) fn sent(&self, command: &str) -> usize {
        self.links.sent[counted(command)].load(Ordering::SeqCst)
    }

    /// How many replies to `command` the server sent back so far: a command held back has one
    /// only once it is let through and the server ran it.
    pub(crate) fn answered(&self, command: &str) -> usize {
        self.links.answered[counted(command)].load(Ordering::SeqCst)
    }

    /// Holds back everything on the way in either direction, or lets it through again.
    pub(crate) fn stall(&self, stalled: bool) {
        self.links.stalled.send_replace(stalled);
    }

    /// Holds back `command` on its way, or lets it through again.
    pub(crate) fn stall_command(&self, command: Option<&'static str>) {
        self.links.stalled_command.send_replace(command);
    }

    /// Holds back the next `command` on its connection alone, or lets it through again: what other
    /// connections send overtakes it.
    pub(crate) fn stall_one(&self, command: Option<&'static str>) {
        let once = command.map(|command| Once {
            command,
            passes: 0,
            taken: false,
        });
        self.links.stalled_once.send_replace(once);
    }

    /// As [`stall_one`](Self::stall_one), once at most `passes` of the next `command`s went
    /// through.
    pub(crate) fn stall_one_after(&self, command: &'static str, passes: usize) {
        self.links.stalled_once.send_replace(Some(Once {
            command,
            passes,
            taken: false,
        }));
    }

    /// Holds back the replies of every connection whose last request names `command`, or lets
    /// them through again. The request itself reaches the server, which answers it.
    pub(crate) fn hold_replies(&self, command: Option<&'static str>) {
        self.links.held_replies.send_replace(command);
    }

    /// Closes the connection accepted `nth`, counted from zero, and every new one from now on.
    pub(crate) fn cut(&self, nth: usize) {
        self.links.refusing.store(true, Ordering::SeqCst);
        self.links.open.lock().expect("proxy links")[nth].0.abort();
    }

    /// Closes one connection right after the next reply to `command`, and refuses new ones until
    /// [`accept`](Self::accept).
    pub(crate) fn cut_after_reply(&self, command: &'static str) {
        *self.links.last_reply.lock().expect("last reply") = Some(command);
    }

    /// Closes one connection when the next `command` arrives on it, which the server never gets,
    /// and refuses new ones until [`accept`](Self::accept).
    pub(crate) fn cut_at_request(&self, command: &'static str) {
        self.cut_at_requests(command, 1);
    }

    /// As [`cut_at_request`](Self::cut_at_request), for each of the next `times` `command`s.
    pub(crate) fn cut_at_requests(&self, command: &'static str, times: usize) {
        *self
            .links
            .last_request
            .lock()
            .expect("last request command") = Some((command, times));
    }

    /// Accepts new connections again.
    pub(crate) fn accept(&self) {
        self.links.refusing.store(false, Ordering::SeqCst);
    }

    /// How many connections were accepted so far.
    pub(crate) fn accepted(&self) -> usize {
        self.links.open.lock().expect("proxy links").len()
    }

    /// Closes every connection whose last request names `command`, with whatever reply it was
    /// still to carry, and says how many there were. New connections are accepted.
    pub(crate) fn sever(&self, command: &str) -> usize {
        let open = self.links.open.lock().expect("proxy links");
        open.iter()
            .filter(|(link, last)| !link.is_finished() && names(last, command))
            .inspect(|(link, _)| link.abort())
            .count()
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accepting.abort();
        for (link, _) in self.links.open.lock().expect("proxy links").iter() {
            link.abort();
        }
    }
}
