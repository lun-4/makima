use std::{
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
    thread,
};

use flume::{Receiver, Sender};
use makima_protocol::rpc::RpcError;
use serde::de::DeserializeOwned;
use smol::{Executor, Task, block_on};
use ukai_protocol::{
    CONFIRM_CODE, CopyInfo, CopyPlan as Plan, Message, NewThread as New, PRIMARY_OFFLINE_CODE,
    Placement as Place, Route as Routed, ask,
};

use crate::{
    api::{
        CopyPlan, CoreError, CoreListener, MachineChoice, Model, NewThread, Placement, Route,
        Started, Store, StoreError, ThreadListener, Ticket,
    },
    daemon,
    failure::Failure,
    hub::{Hub, Known, project_copy},
    phone::Phone,
    thread::{Follower, ThreadHandle},
    vault::{Kept, Vault},
    wire,
};

const THREAD_NAME: &str = "ukai-phone";
const UNKNOWN_THREAD: &str = "the thread is not there any more";

/// One for the whole app.
#[derive(uniffi::Object)]
pub struct Core {
    hub: Arc<Hub>,
    orders: Sender<Order>,
}

enum Order {
    Start,
    Stop,
    Enrolled(Arc<Phone>),
    NetworkChanged,
    Forget,
}

#[uniffi::export]
impl Core {
    #[uniffi::constructor]
    #[must_use]
    pub fn new(store: Arc<dyn Store>, listener: Arc<dyn CoreListener>) -> Arc<Self> {
        let executor = Arc::new(Executor::new());
        let (vault, problem) = Vault::open(store);
        let hub = Arc::new(Hub::new(Arc::clone(&executor), Arc::new(vault), listener));
        if let Some(error) = problem {
            let text = format!("What this phone had stored cannot be read: {error}");
            let hub = Arc::clone(&hub);
            executor
                .spawn(async move { hub.notice(text, true, None) })
                .detach();
        }
        let (orders, received) = flume::unbounded();
        let follow_orders = executor.spawn(Conductor::new(Arc::clone(&hub)).run(received));
        let spawned = thread::Builder::new()
            .name(THREAD_NAME.to_owned())
            .spawn(move || run(&executor, follow_orders));
        if let Err(error) = spawned {
            tracing::error!(%error, "the core has no thread");
        }
        Arc::new(Self { hub, orders })
    }

    #[must_use]
    pub fn is_enrolled(&self) -> bool {
        self.hub.vault.kept().is_some()
    }

    /// Makes this phone one of the user's devices, called `name`. Then it is started as well.
    pub async fn enroll(&self, ticket: Ticket, name: String) -> Result<(), CoreError> {
        let (hub, orders) = (Arc::clone(&self.hub), self.orders.clone());
        self.finish(async move {
            let key = hub.vault.enrolling_key(&ticket.secret).map_err(unsaved)?;
            let kept = Kept::new(key, name, &ticket);
            let vault = Arc::clone(&hub.vault);
            let phone = Phone::new(Arc::clone(&hub.executor), vault, kept.clone());
            let enrolled = phone.enroll(&ticket.secret).await;
            // Before anything else runs: the machine tells its directory at once.
            let stored = enrolled.and_then(|()| hub.vault.enrolled(kept).map_err(unsaved));
            match stored {
                Ok(()) => {
                    let _ = orders.send(Order::Enrolled(phone));
                    Ok(())
                }
                Err(failure) => {
                    phone.close().await;
                    Err(failure)
                }
            }
        })
        .await
    }

    /// Connects, and stays connected until [`Self::stop`].
    pub fn start(&self) {
        self.order(Order::Start);
    }

    /// For an app that goes to the background. Open threads wait, and go on with the next start.
    pub fn stop(&self) {
        self.order(Order::Stop);
    }

    /// The phone woke up or is on another network, so a link may only look alive.
    pub fn network_changed(&self) {
        self.order(Order::NetworkChanged);
    }

    /// Deletes the key. The machines go on listing this phone until it is revoked there.
    pub fn forget(&self) {
        self.order(Order::Forget);
    }

    /// Where a message would go. `machine` is one that the user chose.
    pub async fn route(
        &self,
        text: String,
        project: Option<String>,
        machine: Option<String>,
    ) -> Result<Route, CoreError> {
        let hub = Arc::clone(&self.hub);
        self.finish(async move { route(&hub, text, project, machine).await.map(shown_route) })
            .await
    }

    /// What it takes to have the project on `machine`. It can take a while.
    pub async fn copy_plan(&self, project: String, machine: String) -> Result<CopyPlan, CoreError> {
        let hub = Arc::clone(&self.hub);
        self.finish(async move {
            let asked = ask::PlanCopy {
                project,
                to: machine,
                from: None,
            };
            Ok(shown_plan(wire::ask(&hub.phone()?, asked).await?))
        })
        .await
    }

    /// `refresh` asks the providers again.
    pub async fn models(&self, machine: String, refresh: bool) -> Result<Vec<Model>, CoreError> {
        let hub = Arc::clone(&self.hub);
        self.finish(async move {
            let asked = ask::ListModels {
                machine: Some(machine),
                refresh,
            };
            let models = wire::ask(&hub.phone()?, asked).await?.into_iter();
            Ok(models
                .map(|model| Model {
                    id: model.id,
                    provider: model.provider,
                })
                .collect())
        })
        .await
    }

    pub async fn start_thread(&self, thread: NewThread) -> Result<Started, CoreError> {
        let hub = Arc::clone(&self.hub);
        self.finish(async move { start_thread(&hub, thread).await })
            .await
    }

    /// Ends its worker. The next message starts another one.
    pub async fn stop_thread(&self, id: String) -> Result<(), CoreError> {
        let hub = Arc::clone(&self.hub);
        self.finish(async move {
            let machine = machine_of(&hub, &id)?;
            let asked = ask::StopThread {
                machine,
                thread: id,
            };
            wire::ask(&hub.phone()?, asked).await
        })
        .await
    }

    /// Deletes it with everything that was said in it.
    pub async fn delete_thread(&self, id: String) -> Result<(), CoreError> {
        let hub = Arc::clone(&self.hub);
        self.finish(async move {
            let machine = machine_of(&hub, &id)?;
            let asked = ask::DeleteThread {
                machine,
                thread: id,
            };
            wire::ask(&hub.phone()?, asked).await
        })
        .await
    }

    /// Follows a thread until the handle is closed, over lost links too.
    #[must_use]
    pub fn open_thread(&self, id: String, listener: Arc<dyn ThreadListener>) -> Arc<ThreadHandle> {
        let (handle, commands) = ThreadHandle::new();
        let follower = Follower::new(Arc::clone(&self.hub), id, listener, commands);
        self.hub.executor.spawn(follower.run()).detach();
        Arc::new(handle)
    }
}

impl Core {
    fn order(&self, order: Order) {
        let _ = self.orders.send(order);
    }

    /// Does the work on the core's thread, to the end also when the app stops waiting.
    async fn finish<T: Send + 'static>(
        &self,
        work: impl Future<Output = Result<T, Failure>> + Send + 'static,
    ) -> Result<T, CoreError> {
        let (reply, answer) = flume::bounded(1);
        let work = async move {
            let _ = reply.send(work.await);
        };
        self.hub.executor.spawn(work).detach();
        let answer = answer.into_recv_async().await;
        Ok(answer.map_err(|_| CoreError::NotConnected)??)
    }
}

/// Ends when the [`Core`] is gone. A listener that throws ends only the task that called it.
fn run(executor: &Executor<'static>, mut orders: Task<()>) {
    let mut work = || block_on(executor.run(&mut orders));
    while catch_unwind(AssertUnwindSafe(&mut work)).is_err() {
        tracing::error!("a task of the core panicked");
    }
}

/// Starts and stops one after the other, however fast the app asks for it.
struct Conductor {
    hub: Arc<Hub>,
    running: Option<Running>,
}

struct Running {
    phone: Arc<Phone>,
    task: Task<()>,
    nudges: Sender<()>,
}

impl Conductor {
    fn new(hub: Arc<Hub>) -> Self {
        Self { hub, running: None }
    }

    async fn run(mut self, orders: Receiver<Order>) {
        while let Ok(order) = orders.recv_async().await {
            match order {
                Order::Start => {
                    if self
                        .running
                        .as_ref()
                        .is_some_and(|it| !it.task.is_finished())
                    {
                        continue;
                    }
                    self.stop().await;
                    if let Some(kept) = self.hub.vault.kept() {
                        let (executor, vault) = (&self.hub.executor, &self.hub.vault);
                        let phone = Phone::new(Arc::clone(executor), Arc::clone(vault), kept);
                        self.start(phone);
                    }
                }
                Order::Stop => self.stop().await,
                Order::Enrolled(phone) => {
                    self.stop().await;
                    self.start(phone);
                }
                Order::NetworkChanged => {
                    if let Some(running) = &self.running {
                        running.phone.network_changed();
                        let _ = running.nudges.try_send(());
                    }
                }
                Order::Forget => {
                    self.stop().await;
                    if let Err(error) = self.hub.vault.forget() {
                        let text = format!("The key of this phone is still stored: {error}");
                        self.hub.notice(text, true, None);
                    }
                    self.hub.change(|known| *known = Known::default());
                }
            }
        }
        self.stop().await;
    }

    fn start(&mut self, phone: Arc<Phone>) {
        self.hub.set_phone(Some(Arc::clone(&phone)));
        let (nudges, nudged) = flume::bounded(1);
        let task = daemon::run(Arc::clone(&self.hub), Arc::clone(&phone), nudged);
        self.running = Some(Running {
            phone,
            task: self.hub.executor.spawn(task),
            nudges,
        });
    }

    async fn stop(&mut self) {
        let Some(Running { phone, task, .. }) = self.running.take() else {
            return;
        };
        self.hub.set_phone(None);
        task.cancel().await;
        self.hub.set_contact(None);
        phone.close().await;
    }
}

fn unsaved(error: StoreError) -> Failure {
    Failure::Other(format!("The key of this phone cannot be stored: {error}"))
}

fn machine_of(hub: &Hub, thread: &str) -> Result<String, Failure> {
    let thread = hub.thread(thread);
    let thread = thread.ok_or_else(|| Failure::Other(UNKNOWN_THREAD.to_owned()))?;
    Ok(thread.machine)
}

async fn route(
    hub: &Hub,
    text: String,
    project: Option<String>,
    machine: Option<String>,
) -> Result<Routed, Failure> {
    let message = Box::new(Message {
        text,
        project,
        machine_chosen: machine.is_some(),
        machine,
    });
    wire::ask(&hub.phone()?, ask::RouteMessage { message }).await
}

async fn start_thread(hub: &Hub, thread: NewThread) -> Result<Started, Failure> {
    let NewThread {
        text,
        project,
        machine,
        model,
        copy_from,
        confirmed,
    } = thread;
    let routed = route(hub, text, project, machine).await?;
    // The user may be asked about exactly this, so nothing of it is decided anew after that.
    let next = NewThread {
        text: routed.text,
        project: routed.project,
        machine: Some(routed.machine),
        model,
        copy_from,
        confirmed,
    };
    let new = New {
        machine: next.machine.clone(),
        project: next.project.clone(),
        cwd: None,
        model: next.model.clone(),
        prompt: Some(next.text.clone()).filter(|text| !text.trim().is_empty()),
        from: next.copy_from.clone(),
        confirmed,
    };
    let thread = Box::new(new);
    match wire::ask(&hub.phone()?, ask::StartThread { thread }).await {
        Ok(started) => Ok(Started::Thread {
            machine: started.machine,
            id: started.thread,
        }),
        Err(Failure::Answer(error)) if error.code == CONFIRM_CODE => Ok(Started::ConfirmCopy {
            next: NewThread {
                confirmed: true,
                ..next
            },
            plan: shown_plan(data(error)?),
        }),
        Err(Failure::Answer(error)) if error.code == PRIMARY_OFFLINE_CODE => {
            let reason = error.message.clone();
            let copies: Vec<CopyInfo> = data(error)?;
            Ok(Started::ChooseSource {
                next,
                reason,
                copies: copies.iter().map(project_copy).collect(),
            })
        }
        Err(failure) => Err(failure),
    }
}

/// What an error has beside its message. Without that, there is nothing to choose.
fn data<T: DeserializeOwned>(mut error: RpcError) -> Result<T, Failure> {
    let data = error.data.take().unwrap_or_default();
    serde_json::from_value(data).map_err(|_| error.into())
}

fn shown_plan(plan: Plan) -> CopyPlan {
    CopyPlan {
        from: plan.from,
        files: plan.files,
        bytes: plan.bytes,
        warnings: plan.warnings,
        question: plan.confirm,
    }
}

fn shown_place(place: Place) -> Placement {
    match place {
        Place::Primary => Placement::Primary,
        Place::HasCopy => Placement::HasCopy,
        Place::WillCopy => Placement::WillCopy,
        Place::Scratch => Placement::Scratch,
        Place::Offline => Placement::Offline,
    }
}

fn shown_route(route: Routed) -> Route {
    let machines = route.machines.into_iter().map(|choice| MachineChoice {
        place: shown_place(choice.place),
        machine: choice.machine,
        name: choice.name,
    });
    let machines: Vec<MachineChoice> = machines.collect();
    let chosen = machines
        .iter()
        .find(|choice| choice.machine == route.machine);
    Route {
        text: route.text,
        project: route.project,
        machine_chosen: route.machine_chosen,
        place: chosen.map_or(Placement::Offline, |choice| choice.place),
        machine: route.machine,
        warning: route.warning,
        machines,
    }
}
