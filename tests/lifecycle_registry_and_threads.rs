use std::ops::ControlFlow;
use std::thread;
use std::time::Duration;

use kameo::error::{ActorStopReason, Infallible};
use kameo::prelude::*;
use tokio::sync::watch;

#[derive(Debug, Clone)]
struct StartupFailureActor;

#[derive(Debug, Clone)]
struct StartupFailure;

impl Actor for StartupFailureActor {
    type Args = Self;
    type Error = StartupFailure;

    async fn on_start(
        _state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Err(StartupFailure)
    }
}

#[tokio::test]
async fn startup_failure_is_observable_before_any_message_runs() {
    let actor = StartupFailureActor::spawn(StartupFailureActor);

    let startup = actor.wait_for_startup_result().await;
    assert!(startup.is_err());
    assert!(!actor.is_alive());
}

#[derive(Debug, Default)]
struct PanicRecoveringActor {
    panic_count: usize,
}

impl Actor for PanicRecoveringActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }

    async fn on_panic(
        &mut self,
        _actor_reference: WeakActorRef<Self>,
        _error: PanicError,
    ) -> Result<ControlFlow<ActorStopReason>, Self::Error> {
        self.panic_count += 1;
        Ok(ControlFlow::Continue(()))
    }
}

struct PanicNow;

impl Message<PanicNow> for PanicRecoveringActor {
    type Reply = ();

    async fn handle(
        &mut self,
        _message: PanicNow,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        panic!("planned panic for kameo-testing-assistant");
    }
}

struct ReadPanicCount;

impl Message<ReadPanicCount> for PanicRecoveringActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _message: ReadPanicCount,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.panic_count
    }
}

#[tokio::test]
async fn on_panic_can_keep_stateful_actor_alive_after_handler_panic()
-> Result<(), Box<dyn std::error::Error>> {
    let actor = PanicRecoveringActor::spawn_default();

    let panic_result = actor.ask(PanicNow).await;
    assert!(panic_result.is_err());
    assert!(actor.is_alive());
    assert_eq!(actor.ask(ReadPanicCount).await?, 1);

    actor.stop_gracefully().await?;
    actor.wait_for_shutdown().await;
    Ok(())
}

#[derive(Default)]
struct ShortLivedActor;

impl Actor for ShortLivedActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }
}

struct LinkTolerantActor {
    link_death_count: usize,
    link_death_sender: watch::Sender<usize>,
}

impl LinkTolerantActor {
    fn new(link_death_sender: watch::Sender<usize>) -> Self {
        Self {
            link_death_count: 0,
            link_death_sender,
        }
    }
}

impl Actor for LinkTolerantActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }

    async fn on_link_died(
        &mut self,
        _actor_reference: WeakActorRef<Self>,
        _id: ActorId,
        _reason: ActorStopReason,
    ) -> Result<ControlFlow<ActorStopReason>, Self::Error> {
        self.link_death_count += 1;
        let _ = self.link_death_sender.send(self.link_death_count);
        Ok(ControlFlow::Continue(()))
    }
}

struct ReadLinkDeathCount;

impl Message<ReadLinkDeathCount> for LinkTolerantActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _message: ReadLinkDeathCount,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.link_death_count
    }
}

#[tokio::test]
async fn on_link_died_override_can_make_a_link_observational_not_fatal()
-> Result<(), Box<dyn std::error::Error>> {
    let (link_death_sender, mut link_death_receiver) = watch::channel(0);
    let short_lived = ShortLivedActor::spawn_default();
    let tolerant = LinkTolerantActor::spawn(LinkTolerantActor::new(link_death_sender));

    tolerant.link(&short_lived).await;
    short_lived.kill();
    short_lived.wait_for_shutdown().await;

    link_death_receiver.changed().await?;
    assert_eq!(*link_death_receiver.borrow(), 1);
    assert!(tolerant.is_alive());
    assert_eq!(tolerant.ask(ReadLinkDeathCount).await?, 1);

    tolerant.stop_gracefully().await?;
    tolerant.wait_for_shutdown().await;
    Ok(())
}

#[derive(Debug)]
struct RegisteredLedgerActor {
    entries: Vec<String>,
}

impl RegisteredLedgerActor {
    fn empty() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl Actor for RegisteredLedgerActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }
}

struct AddRegisteredEntry(String);

impl Message<AddRegisteredEntry> for RegisteredLedgerActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        message: AddRegisteredEntry,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.entries.push(message.0);
        self.entries.len()
    }
}

#[tokio::test]
async fn local_registry_is_global_and_unregisters_on_shutdown()
-> Result<(), Box<dyn std::error::Error>> {
    let actor = RegisteredLedgerActor::spawn(RegisteredLedgerActor::empty());
    let name = format!("registered-ledger-{}", actor.id());

    actor.register(name.clone())?;
    let duplicate_register = actor.register(name.clone());
    assert!(duplicate_register.is_err());

    let found = ActorRef::<RegisteredLedgerActor>::lookup(name.as_str())?
        .expect("registered actor is found");
    assert_eq!(
        found
            .ask(AddRegisteredEntry("via registry".to_string()))
            .await?,
        1
    );

    actor.stop_gracefully().await?;
    actor.wait_for_shutdown().await;

    let after_shutdown = ActorRef::<RegisteredLedgerActor>::lookup(name.as_str())?;
    assert!(after_shutdown.is_none());
    Ok(())
}

#[derive(Debug)]
struct BlockingPlaneActor {
    processed: Vec<String>,
}

impl BlockingPlaneActor {
    fn empty() -> Self {
        Self {
            processed: Vec::new(),
        }
    }
}

impl Actor for BlockingPlaneActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }
}

struct BlockingWrite {
    body: String,
}

impl BlockingWrite {
    fn with_body(body: impl Into<String>) -> Self {
        Self { body: body.into() }
    }
}

impl Message<BlockingWrite> for BlockingPlaneActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        message: BlockingWrite,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        thread::sleep(Duration::from_millis(5));
        self.processed.push(message.body);
        self.processed.len()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawn_in_thread_gives_blocking_planes_their_own_actor_thread()
-> Result<(), Box<dyn std::error::Error>> {
    let actor = BlockingPlaneActor::spawn_in_thread(BlockingPlaneActor::empty());

    assert_eq!(
        actor
            .ask(BlockingWrite::with_body("file-like wait"))
            .await?,
        1
    );

    actor.stop_gracefully().await?;
    actor.wait_for_shutdown().await;
    Ok(())
}
