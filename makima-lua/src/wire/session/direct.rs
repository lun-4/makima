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
use makima_protocol::rpc::{CodecError, Message, Notification, RequestId};

use super::{ClientEnd, Link, SessionClient, SessionReceiver, SessionSources, SessionStream, ends};
use crate::tool_calls::SessionSource;
use crate::wire::asks::{AskAnswer, Asks, SessionAsks};
use crate::wire::input::Shared;
use crate::wire::session_call::{Outgoing, SessionCall};
use crate::wire::{LOOPBACK_CLIENT, LOOPBACK_NAME, encode_error};

/// How soon a caller looks again while somebody else drives.
const POLL: Duration = Duration::from_millis(1);

struct DirectLink {
    session: async_lock::Mutex<DirectSession>,
    /// Read by whoever drives the session, who may wait for something
    /// that only a later call brings about.
    calls: flume::Sender<SessionCall>,
}

struct DirectSession {
    stream: SessionStream,
    receiver: SessionReceiver,
    calls: flume::Receiver<SessionCall>,
    asks: Option<SessionAsks>,
    hub: Asks,
    client: ClientId,
    last_request: i64,
}

enum DirectWoken {
    Call(SessionCall),
    Line(Result<String, CodecError>),
    Asks(bool),
}

impl DirectSession {
    fn deliver(&mut self, line: &str) -> Result<(), CodecError> {
        match Message::decode(line)? {
            Message::Request(request) => {
                let id = request.id.clone();
                if let Err(error) = self.receiver.asked(request) {
                    self.respond(&encode_error(id, error)?)?;
                }
            }
            message => {
                if let Some(call) = deliver(&mut self.receiver, message, line.len())? {
                    self.call(call)?;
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

    fn call(&mut self, call: SessionCall) -> Result<(), CodecError> {
        self.last_request += 1;
        let id = RequestId::Number(self.last_request);
        let Outgoing { line, answered: _ } = self.receiver.open_call(id, call)?;
        smol::block_on(self.stream.on_message(Message::decode(&line)?))
    }

    fn drain(&mut self) {
        while let Ok(call) = self.calls.try_recv() {
            self.call(call).expect("a session call passes the codec");
        }
        if let Some(asks) = &self.asks {
            asks.catch_up();
        }
        while let Some(line) = self.stream.try_next().expect("a session line encodes") {
            self.deliver(&line).expect("a session line decodes");
        }
    }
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

    /// Like [`Self::direct`], for one of several clients that share {hub}.
    pub(in crate::wire) async fn direct_as(
        client: ClientId,
        name: &str,
        hub: &Asks,
        session_id: String,
        source: SessionSource,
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
            deliver(&mut receiver, message, line.len()).expect("a stored record decodes");
        })
        .await
        .map_err(|error| error.to_string())?;
        receiver
            .mirror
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
                }),
            }),
        })))
    }
}

impl Link for DirectLink {
    fn call(&self, call: SessionCall) {
        let _ = self.calls.send(call);
        self.drive();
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
                        direct.call(call).expect("a session call passes the codec");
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
