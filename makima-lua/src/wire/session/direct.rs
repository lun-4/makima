//! Both ends of a session on the threads that look, for tests. Every line still
//! passes the codec.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use futures::future::BoxFuture;
use futures_lite::future::{or, pending};
use makima_agent::actor::ActorEvent;
use makima_protocol::ask::AnswerKey;
use makima_protocol::hello::ClientId;
use makima_protocol::method::{REFERENCES_EXPAND, read};
use makima_protocol::reference::{ExpandParams, Expansion};
use makima_protocol::rpc::{CodecError, Message, Notification, Request, RequestId};

use super::{ClientEnd, Link, SessionClient, SessionReceiver, SessionSources, SessionStream, ends};
use crate::tool_calls::SessionSource;
use crate::wire::asks::{AskAnswer, Asks, SessionAsks};
use crate::wire::input::Shared;
use crate::wire::passed::{asked_by, ids_after, is_passed};
use crate::wire::session_call::{Outgoing, SessionCall};
use crate::wire::{LOOPBACK_CLIENT, LOOPBACK_NAME, LuaPort, encode_error, encode_result};

const ONLY_SUBSCRIPTION: u64 = 1;
/// How soon a caller looks again while somebody else drives.
const POLL: Duration = Duration::from_millis(1);

struct DirectLink {
    session: async_lock::Mutex<DirectSession>,
    /// Read by whoever drives the session, who may wait for something
    /// that only a later call brings about.
    calls: flume::Sender<Outward>,
}

enum Outward {
    Call(SessionCall),
    /// Of the client itself.
    Line(String),
}

struct DirectSession {
    stream: SessionStream,
    receiver: SessionReceiver,
    calls: flume::Receiver<Outward>,
    asks: Option<SessionAsks>,
    hub: Asks,
    client: ClientId,
    last_request: i64,
    /// Has the plugins that replace references.
    host: Option<LuaPort>,
    /// Of the host, for the client itself.
    answers: (flume::Sender<String>, flume::Receiver<String>),
}

enum DirectWoken {
    Call(Outward),
    Line(Result<String, CodecError>),
    Asks(bool),
}

impl DirectSession {
    fn deliver(&mut self, line: &str) -> Result<(), CodecError> {
        match Message::decode(line)? {
            Message::Response(response) if response.id.as_ref().is_some_and(is_clients) => {
                self.receiver.pass(line);
            }
            Message::Request(request) => {
                if is_passed(&request.method) {
                    self.receiver.pass(line);
                }
                let id = request.id.clone();
                if let Err(error) = self.receiver.asked(request) {
                    self.respond(&encode_error(id, error)?)?;
                }
            }
            message => {
                let method = match &message {
                    Message::Notification(notification) => notification.method.clone(),
                    Message::Request(_) | Message::Response(_) => String::new(),
                };
                if let Some(call) = deliver(&mut self.receiver, message, line.len())? {
                    self.call(call)?;
                }
                if is_passed(&method) {
                    self.receiver.pass(line);
                }
            }
        }
        Ok(())
    }

    fn respond(&mut self, line: &str) -> Result<(), CodecError> {
        if let Message::Response(response) = Message::decode(line)? {
            self.hub.respond(self.client, response);
        }
        Ok(())
    }

    fn send(&mut self, outward: Outward) -> Result<(), CodecError> {
        match outward {
            Outward::Call(call) => self.call(call),
            Outward::Line(line) => match Message::decode(line.trim_end())? {
                Message::Response(response) => {
                    self.hub.respond(self.client, response);
                    Ok(())
                }
                Message::Request(request) if request.method == REFERENCES_EXPAND => {
                    self.expand(request)
                }
                message => smol::block_on(self.stream.on_message(message)),
            },
        }
    }

    fn expand(&self, request: Request) -> Result<(), CodecError> {
        let Request { id, params, .. } = request;
        let params = read::<REFERENCES_EXPAND>(params)?;
        let (answers, asked) = (self.answers.0.clone(), id.clone());
        let is_taken = self.host.as_ref().is_some_and(|host| {
            host.request::<REFERENCES_EXPAND>(&params, move |expanded| {
                let line = match expanded {
                    Ok(expansion) => encode_result(asked, &expansion),
                    Err(error) => encode_error(asked, error),
                };
                let _ = answers.send(line.expect("an answer encodes"));
            })
        });
        if !is_taken {
            let ExpandParams { text } = params;
            let _ = self.answers.0.send(encode_result(id, &Expansion { text })?);
        }
        Ok(())
    }

    fn call(&mut self, call: SessionCall) -> Result<(), CodecError> {
        self.last_request += 1;
        let id = RequestId::Number(self.last_request);
        let Outgoing { line, answered: _ } = self.receiver.open_call(id, call)?;
        smol::block_on(self.stream.on_message(Message::decode(&line)?))
    }

    fn drain(&mut self) {
        while let Ok(call) = self.calls.try_recv() {
            self.send(call).expect("a session call passes the codec");
        }
        if let Some(asks) = &self.asks {
            asks.catch_up();
        }
        while let Some(line) = self.stream.try_next().expect("a session line encodes") {
            self.deliver(&line).expect("a session line decodes");
        }
        while let Ok(line) = self.answers.1.try_recv() {
            self.deliver(&line).expect("an answer decodes");
        }
    }
}

fn is_clients(id: &RequestId) -> bool {
    asked_by(id).is_some()
}

fn deliver(
    receiver: &mut SessionReceiver,
    message: Message,
    bytes: usize,
) -> Result<Option<SessionCall>, CodecError> {
    match message {
        Message::Notification(Notification { method, params, .. }) => {
            receiver.on_notification(&method, params, bytes)
        }
        Message::Response(response) => {
            receiver.on_response(response);
            Ok(None)
        }
        Message::Request(_) => Ok(None),
    }
}

impl SessionClient {
    /// Both ends on the threads that look, for tests. Every line still passes
    /// the codec.
    pub async fn direct(session_id: String, source: SessionSource) -> Result<Self, String> {
        Self::direct_as(
            LOOPBACK_CLIENT,
            LOOPBACK_NAME,
            &Asks::default(),
            session_id,
            source,
        )
        .await
    }

    /// Like [`Self::direct`], with the plugins of {host}.
    pub async fn direct_on(
        session_id: String,
        source: SessionSource,
        host: LuaPort,
    ) -> Result<Self, String> {
        Self::direct_to(
            (LOOPBACK_CLIENT, LOOPBACK_NAME),
            &Asks::default(),
            session_id,
            source,
            Some(host),
        )
        .await
    }

    /// Like [`Self::direct`], for one of several clients that share {hub}.
    pub(in crate::wire) async fn direct_as(
        client: ClientId,
        name: &str,
        hub: &Asks,
        session_id: String,
        source: SessionSource,
    ) -> Result<Self, String> {
        Self::direct_to((client, name), hub, session_id, source, None).await
    }

    async fn direct_to(
        (client, name): (ClientId, &str),
        hub: &Asks,
        session_id: String,
        source: SessionSource,
        host: Option<LuaPort>,
    ) -> Result<Self, String> {
        let (mut receiver, inbound) = ends(session_id.clone());
        let (sources, asks) = SessionSources::new(source).follow(
            &session_id,
            hub,
            client,
            name,
            Shared::default(),
            false,
        );
        let (stream, head) = SessionStream::open(session_id.clone(), sources, None, &(), |line| {
            let message = Message::decode(&line).expect("a stored record is a message");
            let is_passed = matches!(&message, Message::Notification(it) if is_passed(&it.method));
            deliver(&mut receiver, message, line.len()).expect("a stored record decodes");
            if is_passed {
                receiver.pass(&line);
            }
        })
        .await
        .map_err(|error| error.to_string())?;
        receiver
            .caught_up(head)
            .map_err(|error| error.to_string())?;
        let (calls, inbox) = flume::unbounded();
        Ok(Self(Arc::new(ClientEnd {
            session_id,
            mirror: receiver.mirror(),
            inbound,
            link: Box::new(DirectLink {
                calls,
                session: async_lock::Mutex::new(DirectSession {
                    stream,
                    receiver,
                    calls: inbox,
                    asks,
                    hub: hub.clone(),
                    client,
                    last_request: 0,
                    host,
                    answers: flume::unbounded(),
                }),
            }),
        })))
    }
}

impl Link for DirectLink {
    fn call(&self, call: SessionCall) {
        let _ = self.calls.send(Outward::Call(call));
        self.drive();
    }

    fn write(&self, line: String, _: u64) {
        let _ = self.calls.send(Outward::Line(line));
        self.drive();
    }

    fn last_id(&self) -> i64 {
        ids_after(ONLY_SUBSCRIPTION)
    }

    fn answer(&self, ask: AnswerKey, answer: AskAnswer) {
        let mut direct = self.session.lock_blocking();
        if let Some(line) = direct.receiver.answer(ask, answer) {
            let line = line.expect("an answer encodes");
            direct.respond(&line).expect("an answer decodes");
        }
    }

    fn respond(&self, line: String) {
        let mut direct = self.session.lock_blocking();
        direct.respond(&line).expect("an answer decodes");
    }

    /// Every look brings it up to date.
    fn sync(&self, done: flume::Sender<()>) {
        self.drive();
        let _ = done.send(());
    }

    /// A waiter that holds the session drives it itself.
    fn drive(&self) {
        if let Some(mut direct) = self.session.try_lock() {
            direct.drain();
        }
    }

    fn drive_on(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut direct = self.session.lock().await;
            loop {
                let DirectSession {
                    stream,
                    asks,
                    calls,
                    ..
                } = &mut *direct;
                let woken = or(
                    async {
                        match calls.recv_async().await {
                            Ok(call) => DirectWoken::Call(call),
                            Err(_) => pending().await,
                        }
                    },
                    or(async { DirectWoken::Line(stream.next().await) }, async {
                        match asks {
                            Some(asks) => DirectWoken::Asks(asks.next().await),
                            None => pending().await,
                        }
                    }),
                )
                .await;
                match woken {
                    DirectWoken::Call(call) => {
                        direct.send(call).expect("a session call passes the codec");
                    }
                    DirectWoken::Line(line) => {
                        let line = line.expect("a session line encodes");
                        direct.deliver(&line).expect("a session line decodes");
                    }
                    DirectWoken::Asks(true) => {}
                    DirectWoken::Asks(false) => direct.asks = None,
                }
            }
        })
    }

    fn settle(&self, is_settled: &dyn Fn() -> bool) {
        loop {
            self.drive();
            if is_settled() {
                return;
            }
            thread::sleep(POLL);
        }
    }

    fn replace_actor_events(&self, actor: flume::Receiver<ActorEvent>) {
        let mut direct = self
            .session
            .try_lock()
            .expect("nobody waits on the session");
        direct.stream.actor = Some(actor);
    }
}
