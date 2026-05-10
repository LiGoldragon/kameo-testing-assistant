use kameo::error::Infallible;
use kameo::prelude::*;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Biome {
    Desert,
    Jungle,
    Tundra,
}

impl Biome {
    fn as_name(&self) -> &'static str {
        match self {
            Self::Desert => "desert",
            Self::Jungle => "jungle",
            Self::Tundra => "tundra",
        }
    }
}

#[derive(Clone, Debug)]
struct Camouflage {
    biome: Biome,
    pattern_age_months: usize,
}

impl Camouflage {
    fn for_biome(biome: Biome, pattern_age_months: usize) -> Self {
        Self {
            biome,
            pattern_age_months,
        }
    }

    fn fits(&self, biome: &Biome) -> bool {
        &self.biome == biome && self.pattern_age_months <= 24
    }
}

#[derive(Clone, Debug)]
enum HuntingTool {
    Bow {
        arrows: usize,
        wood: String,
        age_years: usize,
    },
    Rifle {
        rounds: usize,
        caliber: String,
    },
}

impl HuntingTool {
    fn bow(arrows: usize, wood: impl Into<String>, age_years: usize) -> Self {
        Self::Bow {
            arrows,
            wood: wood.into(),
            age_years,
        }
    }

    fn rifle(rounds: usize, caliber: impl Into<String>) -> Self {
        Self::Rifle {
            rounds,
            caliber: caliber.into(),
        }
    }

    fn remaining_uses(&self) -> usize {
        match self {
            Self::Bow { arrows, .. } => *arrows,
            Self::Rifle { rounds, .. } => *rounds,
        }
    }

    fn consume_one_use(&mut self) {
        match self {
            Self::Bow { arrows, .. } => *arrows = arrows.saturating_sub(1),
            Self::Rifle { rounds, .. } => *rounds = rounds.saturating_sub(1),
        }
    }

    fn description(&self) -> String {
        match self {
            Self::Bow {
                arrows,
                wood,
                age_years,
            } => format!("{age_years}-year {wood} bow with {arrows} arrows"),
            Self::Rifle { rounds, caliber } => {
                format!("{caliber} rifle with {rounds} rounds")
            }
        }
    }
}

#[derive(Debug)]
struct HunterActor {
    name: String,
    camouflage: Camouflage,
    hunting_tool: HuntingTool,
    successful_tracks: usize,
}

impl HunterActor {
    fn new(name: impl Into<String>, camouflage: Camouflage, hunting_tool: HuntingTool) -> Self {
        Self {
            name: name.into(),
            camouflage,
            hunting_tool,
            successful_tracks: 0,
        }
    }
}

impl Actor for HunterActor {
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
struct TrackingOutcome {
    hunter_name: String,
    target_biome: String,
    tool: String,
    camouflage_matched: bool,
    successful_tracks: usize,
    remaining_uses: usize,
}

struct TrackQuarry {
    biome: Biome,
}

impl TrackQuarry {
    fn in_biome(biome: Biome) -> Self {
        Self { biome }
    }
}

impl Message<TrackQuarry> for HunterActor {
    type Reply = TrackingOutcome;

    async fn handle(
        &mut self,
        message: TrackQuarry,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        let camouflage_matched = self.camouflage.fits(&message.biome);
        if camouflage_matched && self.hunting_tool.remaining_uses() > 0 {
            self.hunting_tool.consume_one_use();
            self.successful_tracks += 1;
        }

        TrackingOutcome {
            hunter_name: self.name.clone(),
            target_biome: message.biome.as_name().to_string(),
            tool: self.hunting_tool.description(),
            camouflage_matched,
            successful_tracks: self.successful_tracks,
            remaining_uses: self.hunting_tool.remaining_uses(),
        }
    }
}

struct ReplaceEquipment {
    camouflage: Camouflage,
    hunting_tool: HuntingTool,
}

impl ReplaceEquipment {
    fn new(camouflage: Camouflage, hunting_tool: HuntingTool) -> Self {
        Self {
            camouflage,
            hunting_tool,
        }
    }
}

impl Message<ReplaceEquipment> for HunterActor {
    type Reply = ();

    async fn handle(
        &mut self,
        message: ReplaceEquipment,
        _context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.camouflage = message.camouflage;
        self.hunting_tool = message.hunting_tool;
    }
}

struct HuntingDispatchActor {
    hunter: ActorRef<HunterActor>,
    routed_tracks: usize,
}

impl HuntingDispatchActor {
    fn new(hunter: ActorRef<HunterActor>) -> Self {
        Self {
            hunter,
            routed_tracks: 0,
        }
    }
}

impl Actor for HuntingDispatchActor {
    type Args = Self;
    type Error = Infallible;

    async fn on_start(
        state: Self::Args,
        _actor_reference: ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(state)
    }
}

struct RouteTrack {
    biome: Biome,
}

impl RouteTrack {
    fn in_biome(biome: Biome) -> Self {
        Self { biome }
    }
}

impl Message<RouteTrack> for HuntingDispatchActor {
    type Reply = ForwardedReply<TrackQuarry, TrackingOutcome>;

    async fn handle(
        &mut self,
        message: RouteTrack,
        context: &mut Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.routed_tracks += 1;
        context
            .forward(&self.hunter, TrackQuarry::in_biome(message.biome))
            .await
    }
}

#[tokio::test]
async fn one_actor_type_models_many_hunters_by_carried_state()
-> Result<(), Box<dyn std::error::Error>> {
    let desert_hunter = HunterActor::spawn(HunterActor::new(
        "desert scout",
        Camouflage::for_biome(Biome::Desert, 6),
        HuntingTool::bow(3, "yew", 4),
    ));
    let tundra_hunter = HunterActor::spawn(HunterActor::new(
        "tundra scout",
        Camouflage::for_biome(Biome::Tundra, 3),
        HuntingTool::rifle(2, ".308"),
    ));

    let desert_success = desert_hunter
        .ask(TrackQuarry::in_biome(Biome::Desert))
        .await?;
    let tundra_mismatch = tundra_hunter
        .ask(TrackQuarry::in_biome(Biome::Desert))
        .await?;

    assert!(desert_success.camouflage_matched);
    assert_eq!(desert_success.successful_tracks, 1);
    assert_eq!(desert_success.remaining_uses, 2);
    assert!(!tundra_mismatch.camouflage_matched);
    assert_eq!(tundra_mismatch.successful_tracks, 0);
    assert_eq!(tundra_mismatch.remaining_uses, 2);

    tundra_hunter
        .tell(ReplaceEquipment::new(
            Camouflage::for_biome(Biome::Desert, 1),
            HuntingTool::bow(1, "ash", 1),
        ))
        .await?;
    let retuned = tundra_hunter
        .ask(TrackQuarry::in_biome(Biome::Desert))
        .await?;

    assert!(retuned.camouflage_matched);
    assert_eq!(retuned.successful_tracks, 1);
    assert_eq!(retuned.remaining_uses, 0);

    desert_hunter.stop_gracefully().await?;
    tundra_hunter.stop_gracefully().await?;
    desert_hunter.wait_for_shutdown().await;
    tundra_hunter.wait_for_shutdown().await;
    Ok(())
}

#[tokio::test]
async fn context_forward_routes_to_child_without_an_actor_abstraction_layer()
-> Result<(), Box<dyn std::error::Error>> {
    let hunter = HunterActor::spawn(HunterActor::new(
        "routed scout",
        Camouflage::for_biome(Biome::Jungle, 2),
        HuntingTool::bow(2, "bamboo", 1),
    ));
    let dispatch = HuntingDispatchActor::spawn(HuntingDispatchActor::new(hunter.clone()));

    let outcome = dispatch.ask(RouteTrack::in_biome(Biome::Jungle)).await?;

    assert_eq!(outcome.hunter_name, "routed scout");
    assert!(outcome.camouflage_matched);
    assert_eq!(outcome.successful_tracks, 1);

    dispatch.stop_gracefully().await?;
    hunter.stop_gracefully().await?;
    dispatch.wait_for_shutdown().await;
    hunter.wait_for_shutdown().await;
    Ok(())
}
