//! Accepts clients and runs one task per connection.

use std::{io, ops::ControlFlow, sync::Arc, time::Duration};

use bytes::{Bytes, BytesMut};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task, time,
};

use crate::{
    command::{self, Command},
    pubsub::{Hub, Message, Subscriber},
    resp::{self, Reply},
    store::{ListMove, LogState, Store},
};

/// How often to remove expired keys and check the size of the log.
const MAINTENANCE_EVERY: Duration = Duration::from_millis(100);

/// How much a client may send while it waits for an item.
const MAX_WAITING_INPUT: usize = 64 * 1024;

/// Serves clients until the returned future is dropped.
pub async fn run(listener: TcpListener, store: Arc<Store>) {
    tokio::select! {
        () = accept_clients(&listener, &store) => {}
        () = maintain(&store) => {}
    }
}

async fn accept_clients(listener: &TcpListener, store: &Arc<Store>) {
    let hub = Arc::new(Hub::default());
    loop {
        match listener.accept().await {
            Ok((stream, address)) => {
                let session = Session {
                    store: Arc::clone(store),
                    hub: Arc::clone(&hub),
                    subscriber: None,
                };
                tokio::spawn(async move {
                    match serve_client(stream, session).await {
                        Err(error) if !is_disconnect(&error) => {
                            eprintln!("client {address}: {error}");
                        }
                        _ => {}
                    }
                });
            }
            Err(error) => {
                // Usually too many open connections. Pause so the loop does not spin.
                eprintln!("cannot accept a client: {error}");
                time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// Whether a client left without closing the connection properly.
///
/// That is normal: programs crash, and `redis-cli` on Windows always does it.
fn is_disconnect(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::NotConnected
    )
}

async fn maintain(store: &Arc<Store>) {
    let mut ticks = time::interval(MAINTENANCE_EVERY);
    ticks.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let purging = Arc::clone(store);
        if let Err(error) = task::spawn_blocking(move || purging.purge_expired()).await {
            eprintln!("cannot remove expired keys: {error}");
        }
        if store.log_is_bloated() && store.is_writable() && store.log_state() == LogState::Ready {
            rewrite_log_in_background(store);
        }
    }
}

fn rewrite_log_in_background(store: &Arc<Store>) {
    let store = Arc::clone(store);
    task::spawn_blocking(move || {
        if let Err(error) = store.rewrite_log() {
            eprintln!("cannot rewrite the log: {error}");
        }
    });
}

/// Answers one client until it disconnects, quits or breaks the protocol.
async fn serve_client(mut stream: TcpStream, mut session: Session) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut input = BytesMut::with_capacity(4096);
    let mut output = BytesMut::new();

    loop {
        // Both branches can be cancelled without losing data.
        let mut flow = tokio::select! {
            read = stream.read_buf(&mut input) => {
                if read? == 0 {
                    break;
                }
                // One read may hold several requests, so answer them all with one write.
                session.answer_all(&mut input, &mut output)
            }
            message = next_message(&mut session.subscriber) => match message {
                Some(message) => {
                    message_reply(message).encode(&mut output);
                    ControlFlow::Continue(())
                }
                None => ControlFlow::Break(Stop::Close),
            },
        };
        // Later requests must be answered after this one, so they wait as well.
        while let ControlFlow::Break(Stop::Wait(request)) = flow {
            stream.write_all(&output).await?;
            output.clear();
            flow = match wait_for_item(&mut stream, &mut input, &session.store, &request).await? {
                Some(reply) => {
                    reply.encode(&mut output);
                    session.answer_all(&mut input, &mut output)
                }
                None => ControlFlow::Break(Stop::Close),
            };
        }
        stream.write_all(&output).await?;
        output.clear();
        if flow.is_break() {
            break;
        }
    }
    // Cancel subscriptions before the client can see that the connection closed.
    drop(session);
    stream.shutdown().await
}

/// Runs a move once there is an item. Returns `None` if the client disconnects first.
async fn wait_for_item(
    stream: &mut TcpStream,
    input: &mut BytesMut,
    store: &Store,
    request: &BlockingMove,
) -> io::Result<Option<Reply>> {
    let timeout = async {
        match request.timeout {
            Some(timeout) => time::sleep(timeout).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(timeout);
    let waiting = store.wait_for_items(&request.action.source);
    loop {
        if !store.is_writable() {
            return Ok(Some(log_failed()));
        }
        match store.list_move(&request.action) {
            Ok(None) => {}
            Ok(Some(item)) => return Ok(Some(Reply::Bulk(item))),
            Err(error) => return Ok(Some(command::store_error(&error))),
        }
        tokio::select! {
            () = waiting.items_added() => {}
            () = &mut timeout => return Ok(Some(Reply::NullArray)),
            // Reading is how a disconnect is noticed.
            read = stream.read_buf(input), if input.len() < MAX_WAITING_INPUT => {
                if read? == 0 {
                    return Ok(None);
                }
            }
        }
    }
}

fn log_failed() -> Reply {
    Reply::Error("MISCONF cannot write to the append-only log".to_owned())
}

/// Waits for a message, or forever if the client has no subscriptions.
async fn next_message(subscriber: &mut Option<Subscriber>) -> Option<Message> {
    match subscriber {
        Some(subscriber) => subscriber.next().await,
        None => std::future::pending().await,
    }
}

/// A move that waits for an item.
struct BlockingMove {
    action: ListMove,
    timeout: Option<Duration>,
}

/// Why no more requests can be answered for now.
enum Stop {
    /// The connection should be closed.
    Close,
    /// This request has to wait.
    Wait(BlockingMove),
}

/// What the server knows about one client.
struct Session {
    store: Arc<Store>,
    hub: Arc<Hub>,
    /// Present while the client is subscribed to at least one channel.
    subscriber: Option<Subscriber>,
}

impl Session {
    /// Answers every complete request in `input`, adding the replies to `output`.
    ///
    /// Returns `Break` if it had to stop before the end.
    fn answer_all(&mut self, input: &mut BytesMut, output: &mut BytesMut) -> ControlFlow<Stop> {
        loop {
            match resp::parse_request(input) {
                Ok(None) => return ControlFlow::Continue(()),
                Ok(Some(args)) if args.is_empty() => {}
                Ok(Some(args)) => self.answer(&args, output)?,
                Err(error) => {
                    Reply::Error(format!("ERR Protocol error: {error}")).encode(output);
                    return ControlFlow::Break(Stop::Close);
                }
            }
        }
    }

    fn answer(&mut self, args: &[Bytes], output: &mut BytesMut) -> ControlFlow<Stop> {
        let command = match Command::from_args(args) {
            Ok(command) => command,
            Err(error) => {
                Reply::Error(format!("ERR {error}")).encode(output);
                return ControlFlow::Continue(());
            }
        };
        let reply = match command {
            Command::Quit => {
                Reply::Simple("OK").encode(output);
                return ControlFlow::Break(Stop::Close);
            }
            Command::Subscribe(channels) => {
                self.subscribe(&channels, output);
                return ControlFlow::Continue(());
            }
            Command::Unsubscribe(channels) => {
                self.unsubscribe(channels, output);
                return ControlFlow::Continue(());
            }
            Command::Ping(message) if self.subscriber.is_some() => Reply::Array(vec![
                Reply::Bulk(Bytes::from_static(b"pong")),
                Reply::Bulk(message.unwrap_or_default()),
            ]),
            // In this mode messages can arrive at any time, so a client could not
            // tell them apart from the reply to an ordinary command.
            _ if self.subscriber.is_some() => {
                let name = args.first().map_or(&[][..], |name| name);
                let name = command::shown_name(name).to_lowercase();
                Reply::Error(format!(
                    "ERR Can't execute '{name}': only SUBSCRIBE / UNSUBSCRIBE / PING / QUIT \
                     are allowed in this context"
                ))
            }
            Command::Ping(None) => Reply::Simple("PONG"),
            Command::Ping(Some(message)) | Command::Echo(message) => Reply::Bulk(message),
            Command::Publish { channel, payload } => {
                command::count(self.hub.publish(&channel, &payload))
            }
            Command::BlockingMove { action, timeout } => {
                return ControlFlow::Break(Stop::Wait(BlockingMove { action, timeout }));
            }
            Command::RewriteLog => self.rewrite_log(),
            Command::Data(command) if command.is_write() && !self.store.is_writable() => {
                log_failed()
            }
            Command::Data(command) if command.may_grow() && !self.store.make_room() => {
                Reply::Error("OOM command not allowed when used memory > 'maxmemory'.".to_owned())
            }
            Command::Data(command) => command.execute(&self.store),
        };
        reply.encode(output);
        ControlFlow::Continue(())
    }

    fn rewrite_log(&self) -> Reply {
        match self.store.log_state() {
            LogState::Disabled => Reply::Error("ERR the append-only log is disabled".to_owned()),
            LogState::Rewriting => Reply::Error(
                "ERR Background append only file rewriting already in progress".to_owned(),
            ),
            LogState::Ready => {
                rewrite_log_in_background(&self.store);
                Reply::Simple("Background append only file rewriting started")
            }
        }
    }

    fn subscribe(&mut self, channels: &[Bytes], output: &mut BytesMut) {
        let hub = &self.hub;
        let subscriber = self
            .subscriber
            .get_or_insert_with(|| Subscriber::new(Arc::clone(hub)));
        for channel in channels {
            subscriber.subscribe(channel);
            let joined = subscriber.channels().len();
            subscription_reply("subscribe", Some(channel), joined).encode(output);
        }
    }

    fn unsubscribe(&mut self, mut channels: Vec<Bytes>, output: &mut BytesMut) {
        if channels.is_empty() {
            if let Some(subscriber) = &self.subscriber {
                channels.extend(subscriber.channels().cloned());
            }
        }
        if channels.is_empty() {
            subscription_reply("unsubscribe", None, 0).encode(output);
        }
        for channel in &channels {
            let left = self.subscriber.as_mut().map_or(0, |subscriber| {
                subscriber.unsubscribe(channel);
                subscriber.channels().len()
            });
            subscription_reply("unsubscribe", Some(channel), left).encode(output);
        }
        if self
            .subscriber
            .as_ref()
            .is_some_and(|s| s.channels().len() == 0)
        {
            self.subscriber = None;
        }
    }
}

fn subscription_reply(kind: &'static str, channel: Option<&Bytes>, joined: usize) -> Reply {
    Reply::Array(vec![
        Reply::Bulk(Bytes::from_static(kind.as_bytes())),
        channel.map_or(Reply::Null, |channel| Reply::Bulk(channel.clone())),
        command::count(joined),
    ])
}

fn message_reply(message: Message) -> Reply {
    Reply::Array(vec![
        Reply::Bulk(Bytes::from_static(b"message")),
        Reply::Bulk(message.channel),
        Reply::Bulk(message.payload),
    ])
}
