use std::mem;
use std::time::Duration;

use kameo::error::Infallible;
use kameo::prelude::*;
use tokio::sync::oneshot;

#[derive(Clone, Debug)]
struct MemoryLedgerActor {
    actor_name: String,
    opened_items: Vec<String>,
    notes: Vec<String>,
    mutation_count: usize,
}

impl MemoryLedgerActor {
    fn named(actor_name: impl Into<String>) -> Self {
        Self {
            actor_name: actor_name.into(),
            opened_items: Vec::new(),
            notes: Vec::new(),
            mutation_count: 0,
        }
    }

    fn snapshot(&self) -> LedgerSnapshot {
        LedgerSnapshot {
            actor_name: self.actor_name.clone(),
            opened_items: self.opened_items.clone(),
            notes: self.notes.clone(),
            mutation_count: self.mutation_count,
        }
    }
}

impl Actor for MemoryLedgerActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, kameo::Reply)]
struct LedgerSnapshot {
    actor_name: String,
    opened_items: Vec<String>,
    notes: Vec<String>,
    mutation_count: usize,
}

struct OpenItem {
    title: String,
}

impl OpenItem {
    fn titled(title: impl Into<String>) -> Self {
        Self {
            title: title.into(),
        }
    }
}

impl Message<OpenItem> for MemoryLedgerActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        message: OpenItem,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.opened_items.push(message.title);
        self.mutation_count += 1;
        self.mutation_count
    }
}

struct AddNote {
    body: String,
}

impl AddNote {
    fn with_body(body: impl Into<String>) -> Self {
        Self { body: body.into() }
    }
}

impl Message<AddNote> for MemoryLedgerActor {
    type Reply = LedgerSnapshot;

    async fn handle(
        &mut self,
        message: AddNote,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.notes.push(message.body);
        self.mutation_count += 1;
        self.snapshot()
    }
}

struct ReadLedger;

impl Message<ReadLedger> for MemoryLedgerActor {
    type Reply = LedgerSnapshot;

    async fn handle(
        &mut self,
        _message: ReadLedger,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.snapshot()
    }
}

struct StopAndReadLedger;

impl Message<StopAndReadLedger> for MemoryLedgerActor {
    type Reply = LedgerSnapshot;

    async fn handle(
        &mut self,
        _message: StopAndReadLedger,
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        context.stop();
        self.snapshot()
    }
}

struct LedgerHandle {
    actor_reference: ActorRef<MemoryLedgerActor>,
}

impl LedgerHandle {
    fn start(actor_name: impl Into<String>) -> Self {
        Self {
            actor_reference: MemoryLedgerActor::spawn(MemoryLedgerActor::named(actor_name)),
        }
    }

    async fn open_item(&self, title: impl Into<String>) -> Result<usize, SendError<OpenItem>> {
        self.actor_reference.ask(OpenItem::titled(title)).await
    }

    async fn add_note(
        &self,
        body: impl Into<String>,
    ) -> Result<LedgerSnapshot, SendError<AddNote>> {
        self.actor_reference.ask(AddNote::with_body(body)).await
    }

    async fn read(&self) -> Result<LedgerSnapshot, SendError<ReadLedger>> {
        self.actor_reference.ask(ReadLedger).await
    }

    async fn stop(self) {
        self.actor_reference
            .stop_gracefully()
            .await
            .expect("stop sent");
        self.actor_reference.wait_for_shutdown().await;
    }
}

#[tokio::test]
async fn actor_type_carries_the_runtime_state() -> Result<(), Box<dyn std::error::Error>> {
    assert!(mem::size_of::<MemoryLedgerActor>() > 0);

    let ledger = MemoryLedgerActor::spawn(MemoryLedgerActor::named("designer-assistant"));
    ledger.wait_for_startup().await;

    assert_eq!(ledger.ask(OpenItem::titled("kameo spike")).await?, 1);
    let after_note = ledger
        .ask(AddNote::with_body("state lives on Self"))
        .await?;
    let after_read = ledger.ask(ReadLedger).await?;

    assert_eq!(after_note, after_read);
    assert_eq!(after_read.actor_name, "designer-assistant");
    assert_eq!(after_read.opened_items, ["kameo spike"]);
    assert_eq!(after_read.notes, ["state lives on Self"]);
    assert_eq!(after_read.mutation_count, 2);

    ledger.stop_gracefully().await?;
    ledger.wait_for_shutdown().await;
    Ok(())
}

#[tokio::test]
async fn prepared_actor_can_be_run_in_the_test_task_and_return_final_state()
-> Result<(), Box<dyn std::error::Error>> {
    let prepared_actor = MemoryLedgerActor::prepare();
    let actor_reference = prepared_actor.actor_ref().clone();

    actor_reference
        .tell(OpenItem::titled("queued before run"))
        .await?;
    actor_reference
        .tell(AddNote::with_body("also queued before run"))
        .await?;

    let stop_task = tokio::spawn(async move { actor_reference.ask(StopAndReadLedger).await });

    let (final_actor, stop_reason) = prepared_actor
        .run(MemoryLedgerActor::named("prepared-ledger"))
        .await?;
    let stop_snapshot = stop_task.await??;

    assert!(matches!(stop_reason, ActorStopReason::Normal));
    assert_eq!(final_actor.snapshot(), stop_snapshot);
    assert_eq!(stop_snapshot.opened_items, ["queued before run"]);
    assert_eq!(stop_snapshot.notes, ["also queued before run"]);

    Ok(())
}

#[tokio::test]
async fn typed_handle_and_recipients_hide_runtime_shape_without_wrapping_actor_trait()
-> Result<(), Box<dyn std::error::Error>> {
    let ledger = LedgerHandle::start("handle-ledger");

    assert_eq!(ledger.open_item("handled item").await?, 1);
    let note_snapshot = ledger.add_note("sent through handle").await?;
    assert_eq!(note_snapshot.mutation_count, 2);
    assert_eq!(ledger.read().await?, note_snapshot);

    let note_recipient = ledger.actor_reference.clone().recipient::<AddNote>();
    note_recipient
        .tell(AddNote::with_body("sent through recipient"))
        .await?;

    let read_recipient = ledger
        .actor_reference
        .clone()
        .reply_recipient::<ReadLedger>();
    let snapshot = read_recipient.ask(ReadLedger).await?;

    assert_eq!(
        snapshot.notes,
        ["sent through handle", "sent through recipient"]
    );
    assert_eq!(snapshot.mutation_count, 3);

    ledger.stop().await;
    Ok(())
}

#[derive(Debug)]
struct EchoActor {
    prefix: String,
    delegated_reply_count: usize,
}

impl EchoActor {
    fn with_prefix(prefix: impl Into<String>) -> Self {
        Self {
            prefix: prefix.into(),
            delegated_reply_count: 0,
        }
    }
}

impl Actor for EchoActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }
}

struct SlowEcho {
    word: String,
    started: oneshot::Sender<()>,
}

impl SlowEcho {
    fn new(word: impl Into<String>, started: oneshot::Sender<()>) -> Self {
        Self {
            word: word.into(),
            started,
        }
    }
}

impl Message<SlowEcho> for EchoActor {
    type Reply = DelegatedReply<String>;

    async fn handle(
        &mut self,
        message: SlowEcho,
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.delegated_reply_count += 1;
        let prefix = self.prefix.clone();
        let word = message.word;
        let _ = message.started.send(());

        context.spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            format!("{prefix}: {word}")
        })
    }
}

struct ReadDelegatedReplyCount;

impl Message<ReadDelegatedReplyCount> for EchoActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _message: ReadDelegatedReplyCount,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.delegated_reply_count
    }
}

#[tokio::test]
async fn delegated_reply_keeps_actor_mailbox_available() -> Result<(), Box<dyn std::error::Error>> {
    let echo = EchoActor::spawn(EchoActor::with_prefix("reply"));
    let (started_sender, started_receiver) = oneshot::channel();

    let echo_for_slow_reply = echo.clone();
    let slow_reply = tokio::spawn(async move {
        echo_for_slow_reply
            .ask(SlowEcho::new("after task", started_sender))
            .await
    });

    started_receiver.await?;

    let count = echo.ask(ReadDelegatedReplyCount).await?;
    assert_eq!(count, 1);

    let reply = slow_reply.await??;
    assert_eq!(reply, "reply: after task");

    echo.stop_gracefully().await?;
    echo.wait_for_shutdown().await;
    Ok(())
}
