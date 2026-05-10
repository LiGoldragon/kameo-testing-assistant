use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

use kameo::error::Infallible;
use kameo::prelude::*;
use kameo::supervision::RestartPolicy;
use tokio::sync::{oneshot, watch};
use tokio::time::timeout;

#[derive(Default)]
struct GateActor {
    processed: Vec<String>,
}

impl Actor for GateActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }
}

struct HoldUntilReleased {
    started: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

impl HoldUntilReleased {
    fn new(started: oneshot::Sender<()>, release: oneshot::Receiver<()>) -> Self {
        Self { started, release }
    }
}

impl Message<HoldUntilReleased> for GateActor {
    type Reply = ();

    async fn handle(
        &mut self,
        message: HoldUntilReleased,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        let _ = message.started.send(());
        let _ = message.release.await;
        self.processed.push("hold".to_string());
    }
}

struct MarkProcessed {
    label: String,
}

impl MarkProcessed {
    fn labeled(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
        }
    }
}

impl Message<MarkProcessed> for GateActor {
    type Reply = ();

    async fn handle(
        &mut self,
        message: MarkProcessed,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.processed.push(message.label);
    }
}

struct ReadProcessed;

impl Message<ReadProcessed> for GateActor {
    type Reply = Vec<String>;

    async fn handle(
        &mut self,
        _message: ReadProcessed,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.processed.clone()
    }
}

#[tokio::test]
async fn bounded_mailbox_applies_backpressure_to_senders() -> Result<(), Box<dyn std::error::Error>>
{
    let gate = GateActor::spawn_with_mailbox(GateActor::default(), mailbox::bounded(1));
    let (started_sender, started_receiver) = oneshot::channel();
    let (release_sender, release_receiver) = oneshot::channel();

    let gate_for_hold = gate.clone();
    let hold_task = tokio::spawn(async move {
        gate_for_hold
            .tell(HoldUntilReleased::new(started_sender, release_receiver))
            .await
    });
    started_receiver.await?;

    gate.tell(MarkProcessed::labeled("queued")).await?;

    let gate_for_blocked_send = gate.clone();
    let mut blocked_send = Box::pin(tokio::spawn(async move {
        gate_for_blocked_send
            .tell(MarkProcessed::labeled("blocked"))
            .await
    }));

    assert!(
        timeout(Duration::from_millis(30), &mut blocked_send)
            .await
            .is_err(),
        "third send completed while one message was running and one filled the mailbox"
    );

    release_sender.send(()).expect("release receiver is alive");
    hold_task.await??;
    blocked_send.await??;

    let processed = gate.ask(ReadProcessed).await?;
    assert_eq!(processed, ["hold", "queued", "blocked"]);

    gate.stop_gracefully().await?;
    gate.wait_for_shutdown().await;
    Ok(())
}

struct SupervisorActor {
    worker: ActorRef<RestartingWorkerActor>,
}

struct SupervisorArguments {
    starts: Arc<AtomicUsize>,
    generation_sender: watch::Sender<usize>,
}

impl Actor for SupervisorActor {
    type Args = SupervisorArguments;
    type Error = Infallible;

    async fn on_start(
        arguments: Self::Args,
        supervisor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        let starts = arguments.starts;
        let generation_sender = arguments.generation_sender;
        let worker = RestartingWorkerActor::supervise_with(&supervisor_reference, move || {
            RestartingWorkerActor::new(starts.clone(), generation_sender.clone())
        })
        .restart_policy(RestartPolicy::Transient)
        .spawn()
        .await;

        Ok(Self { worker })
    }
}

#[derive(Debug)]
struct RestartingWorkerActor {
    generation: usize,
    starts: Arc<AtomicUsize>,
    generation_sender: watch::Sender<usize>,
}

impl RestartingWorkerActor {
    fn new(starts: Arc<AtomicUsize>, generation_sender: watch::Sender<usize>) -> Self {
        Self {
            generation: 0,
            starts,
            generation_sender,
        }
    }
}

impl Actor for RestartingWorkerActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        mut state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        let generation = state.starts.fetch_add(1, Ordering::SeqCst) + 1;
        state.generation = generation;
        let _ = state.generation_sender.send(generation);
        Ok(state)
    }
}

struct ReadWorkerGeneration;

impl Message<ReadWorkerGeneration> for SupervisorActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _message: ReadWorkerGeneration,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.worker.ask(ReadOwnGeneration).await.unwrap_or(0)
    }
}

impl Message<ReadOwnGeneration> for RestartingWorkerActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _message: ReadOwnGeneration,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.generation
    }
}

struct ReadOwnGeneration;

#[derive(Debug, Clone)]
struct WorkerFailure;

struct FailWithoutCallerHandling;

impl Message<FailWithoutCallerHandling> for RestartingWorkerActor {
    type Reply = Result<(), WorkerFailure>;

    async fn handle(
        &mut self,
        _message: FailWithoutCallerHandling,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        Err(WorkerFailure)
    }
}

struct CrashWorker;

impl Message<CrashWorker> for SupervisorActor {
    type Reply = ();

    async fn handle(
        &mut self,
        _message: CrashWorker,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        let _ = self.worker.tell(FailWithoutCallerHandling).await;
    }
}

#[tokio::test]
async fn transient_supervision_restarts_after_unhandled_tell_error()
-> Result<(), Box<dyn std::error::Error>> {
    let starts = Arc::new(AtomicUsize::new(0));
    let (generation_sender, mut generation_receiver) = watch::channel(0);
    let supervisor = SupervisorActor::spawn(SupervisorArguments {
        starts,
        generation_sender,
    });

    generation_receiver.changed().await?;
    assert_eq!(*generation_receiver.borrow(), 1);
    assert_eq!(supervisor.ask(ReadWorkerGeneration).await?, 1);

    supervisor.tell(CrashWorker).await?;
    generation_receiver.changed().await?;
    assert_eq!(*generation_receiver.borrow(), 2);
    assert_eq!(supervisor.ask(ReadWorkerGeneration).await?, 2);

    supervisor.stop_gracefully().await?;
    supervisor.wait_for_shutdown().await;
    Ok(())
}

struct ResetSupervisorActor {
    worker: ActorRef<ResettingWorkerActor>,
}

struct ResetSupervisorArguments {
    starts: Arc<AtomicUsize>,
    start_sender: watch::Sender<usize>,
}

impl Actor for ResetSupervisorActor {
    type Args = ResetSupervisorArguments;
    type Error = Infallible;

    async fn on_start(
        arguments: Self::Args,
        supervisor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        let worker = ResettingWorkerActor::supervise(
            &supervisor_reference,
            ResettingWorkerActor::new(10, arguments.starts, arguments.start_sender),
        )
        .restart_policy(RestartPolicy::Permanent)
        .spawn()
        .await;

        Ok(Self { worker })
    }
}

#[derive(Clone, Debug)]
struct ResettingWorkerActor {
    value: usize,
    starts: Arc<AtomicUsize>,
    start_sender: watch::Sender<usize>,
}

impl ResettingWorkerActor {
    fn new(value: usize, starts: Arc<AtomicUsize>, start_sender: watch::Sender<usize>) -> Self {
        Self {
            value,
            starts,
            start_sender,
        }
    }
}

impl Actor for ResettingWorkerActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        let start_count = state.starts.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = state.start_sender.send(start_count);
        Ok(state)
    }
}

struct IncreaseResettingWorker;

impl Message<IncreaseResettingWorker> for ResettingWorkerActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _message: IncreaseResettingWorker,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.value += 1;
        self.value
    }
}

impl Message<IncreaseResettingWorker> for ResetSupervisorActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        message: IncreaseResettingWorker,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.worker.ask(message).await.unwrap_or(0)
    }
}

struct ReadResettingWorker;

impl Message<ReadResettingWorker> for ResettingWorkerActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _message: ReadResettingWorker,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.value
    }
}

impl Message<ReadResettingWorker> for ResetSupervisorActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        message: ReadResettingWorker,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.worker.ask(message).await.unwrap_or(0)
    }
}

#[derive(Debug, Clone)]
struct ResetFailure;

struct FailResettingWorker;

impl Message<FailResettingWorker> for ResettingWorkerActor {
    type Reply = Result<(), ResetFailure>;

    async fn handle(
        &mut self,
        _message: FailResettingWorker,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        Err(ResetFailure)
    }
}

impl Message<FailResettingWorker> for ResetSupervisorActor {
    type Reply = ();

    async fn handle(
        &mut self,
        message: FailResettingWorker,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        let _ = self.worker.tell(message).await;
    }
}

#[tokio::test]
async fn supervised_restart_reconstructs_from_args_not_mutated_state()
-> Result<(), Box<dyn std::error::Error>> {
    let starts = Arc::new(AtomicUsize::new(0));
    let (start_sender, mut start_receiver) = watch::channel(0);
    let supervisor = ResetSupervisorActor::spawn(ResetSupervisorArguments {
        starts,
        start_sender,
    });

    start_receiver.changed().await?;
    assert_eq!(*start_receiver.borrow(), 1);

    assert_eq!(supervisor.ask(IncreaseResettingWorker).await?, 11);
    assert_eq!(supervisor.ask(IncreaseResettingWorker).await?, 12);

    supervisor.tell(FailResettingWorker).await?;
    start_receiver.changed().await?;
    assert_eq!(*start_receiver.borrow(), 2);

    assert_eq!(supervisor.ask(ReadResettingWorker).await?, 10);

    supervisor.stop_gracefully().await?;
    supervisor.wait_for_shutdown().await;
    Ok(())
}

#[derive(Default)]
struct LinkedProbeActor {
    received_messages: usize,
}

impl Actor for LinkedProbeActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }
}

struct Probe;

impl Message<Probe> for LinkedProbeActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _message: Probe,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.received_messages += 1;
        self.received_messages
    }
}

#[tokio::test]
async fn default_link_death_stops_the_linked_actor() -> Result<(), Box<dyn std::error::Error>> {
    let left = LinkedProbeActor::spawn_default();
    let right = LinkedProbeActor::spawn_default();

    left.link(&right).await;
    assert_eq!(right.ask(Probe).await?, 1);

    left.kill();
    left.wait_for_shutdown().await;

    let right_reason = right.wait_for_shutdown_result().await?;
    assert!(matches!(
        right_reason,
        ActorStopReason::LinkDied {
            reason,
            ..
        } if matches!(*reason, ActorStopReason::Killed)
    ));

    Ok(())
}
