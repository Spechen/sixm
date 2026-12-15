//! Real QUIC endpoints, confined to ephemeral loopback ports. The seeded virtual link is
//! deterministic for an input trace; TLS sizes and runtime thread timing are not deterministic.
mod support {
    pub mod relay;
}
use larp_net::{Client, Identity, ObjectKind, PlayerState, flags, server};
use std::{
    thread,
    time::{Duration, Instant},
};
use support::relay::{Profile, Relay};

fn eventually(label: &str, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(7);
    while !f() {
        assert!(Instant::now() < deadline, "timed out: {label}");
        thread::sleep(Duration::from_millis(20));
    }
}
fn join(server: &server::Server, index: u64, key: &[u8], p: Profile) -> (Client, Relay) {
    let relay = Relay::new(server.addr, index + 101, p);
    let client = Client::connect(
        &relay.addr.to_string(),
        &format!("test-{index}"),
        Identity::from_pkcs8(key).unwrap(),
    )
    .unwrap();
    (client, relay)
}
fn start(rt: &tokio::runtime::Runtime) -> server::Server {
    rt.block_on(server::start(
        server::ServerOptions {
            bind: ([127, 0, 0, 1], 0).into(),
            max_players: 40,
            ..Default::default()
        },
        |_| {},
    ))
    .unwrap()
}
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}
fn ride(seq: u32, ms: u32, x: f32, oid: u32, seat: i8) -> PlayerState {
    PlayerState {
        seq,
        time: ms,
        pos: [x, 0., 0.],
        vehicle: 99,
        seat_parent: oid,
        seat,
        flags: flags::IN_VEHICLE | if seat == -1 { flags::DRIVER } else { 0 },
        ..Default::default()
    }
}
#[test]
fn shared_drive_on_a_bad_link() {
    let rt = runtime();
    let host = start(&rt);
    let key = || Identity::generate().unwrap().pkcs8().to_vec();
    let (ka, kb) = (key(), key());
    let p = Profile::WAN;
    let (driver, da) = join(&host, 1, &ka, p);
    let (rider, db) = join(&host, 2, &kb, p);
    eventually("driver and rider joined", || {
        driver.view().players.len() == 1 && rider.view().players.len() == 1
    });
    let did = driver.view().id.unwrap();
    let rid = rider.view().id.unwrap();
    driver.spawn_object(ObjectKind::Vehicle, 99, [0.; 3], 0.);
    eventually("one car shared", || rider.view().objects.len() == 1);
    let car = *rider.view().objects.keys().next().unwrap();
    let origin = Instant::now();
    let mut samples = 0;
    let mut age = 0;
    let mut err = 0.0_f32;
    let mut jumps = std::collections::BTreeMap::<u32, f32>::new();
    let mut previous: Option<(u32, f32)> = None;
    let mut seen_seats = [false; 2];
    for seq in 1..=90 {
        let ms = origin.elapsed().as_millis() as u32;
        let x = ms as f32 * 0.035;
        // A brief dropout during the seat change: state must recover once traffic resumes.
        db.outage((33..=35).contains(&seq));
        let s = ride(seq, ms, x, car, -1);
        driver.send_state(s);
        driver.send_object_state(car, s);
        rider.send_state(ride(seq, ms, x, car, if seq < 34 { 0 } else { 1 }));
        if let Some((s, _)) = driver.view().states.get(&rid) {
            if s.seat_parent == car && (0..2).contains(&s.seat) {
                seen_seats[s.seat as usize] = true;
            }
        }
        if let Some((s, _)) = rider.view().object_states.get(&car) {
            if s.seq > 0 {
                samples += 1;
                age = age.max(ms.saturating_sub(s.time));
                err = err.max((x - s.pos[0]).abs());
                if let Some((prev_seq, prev_x)) = previous {
                    assert!(s.seq >= prev_seq, "view rewound");
                    let jump = (s.pos[0] - prev_x).abs();
                    let m = jumps.entry(ms / 1000).or_default();
                    *m = m.max(jump);
                }
                previous = Some((s.seq, s.pos[0]));
            }
        }
        thread::sleep(Duration::from_millis(40));
    }
    let jump = jumps.values().copied().fold(0f32, f32::max);
    println!(
        "case samples max_age_ms max_raw_error_m peak_step_m/sec_bucket up/down UDP bytes per peer\nroad {samples} {age} {err:.1} {jump:.1} {:?} {:?}",
        da.bytes(),
        db.bytes()
    );
    assert!(
        samples >= 30 && age < 1800 && err < 65. && jump < 60.,
        "stalled replication: {samples}/{age}/{err}/{jump}"
    );
    assert_eq!(seen_seats, [true, true]);
    // Go outside ordinary interest while seated: the cabin is still relevant.
    for seq in 91..111 {
        let s = ride(seq, seq * 40, 700., car, -1);
        driver.send_object_state(car, s);
        rider.send_state(ride(seq, seq * 40, 100., car, 1));
        thread::sleep(Duration::from_millis(35));
    }
    eventually("seated rider heard far car", || {
        rider
            .view()
            .object_states
            .get(&car)
            .is_some_and(|s| s.0.pos[0] == 700.)
    });
    let (late, late_link) = join(&host, 3, &key(), p);
    eventually("late join sees one car", || late.view().objects.len() == 1);
    assert_eq!(late.view().objects[&car].owner, did);
    driver.close();
    eventually("owner leaving hands car to another peer", || {
        host.objects().first().is_some_and(|o| o.owner != did)
    });
    let (back, back_link) = join(&host, 1, &ka, p);
    eventually("same identity returns", || back.view().id == Some(did));
    assert_eq!(back.view().objects.len(), 1);
    // Two nearby peers attempt the usual driver action; all views must converge on one owner.
    for seq in 111..125 {
        for c in [&late, &back] {
            c.send_state(ride(seq, seq * 40, 700., car, -1));
        }
        thread::sleep(Duration::from_millis(30));
    }
    late.take(car);
    back.take(car);
    eventually("claim winner is identical everywhere", || {
        let os = host.objects();
        if os.len() != 1 || ![did, late.view().id.unwrap()].contains(&os[0].owner) {
            return false;
        }
        [&late, &back, &rider].iter().all(|c| {
            let v = c.view();
            v.objects.len() == 1 && v.objects.get(&car).is_some_and(|o| o.owner == os[0].owner)
        })
    });
    for c in [rider, back, late] {
        c.close();
    }
    eventually("empty server discarded all copies", || {
        host.players().is_empty() && host.objects().is_empty()
    });
    drop((da, db, back_link, late_link));
    host.task.abort();
    drop(host);
    let restarted = start(&rt);
    let (c, _r) = join(&restarted, 1, &ka, p);
    eventually("fresh server admitted returning client", || {
        c.view().id.is_some()
    });
    assert!(c.view().objects.is_empty() && restarted.objects().is_empty());
}
/// A server that stops says so: its players don't wait for their connection
/// to time out (15 s), and their games may try to come back.
#[test]
fn a_stopping_server_says_goodbye() {
    let rt = runtime();
    let mut server = start(&rt);
    let client = Client::connect(&server.addr.to_string(), "stays", Identity::generate().unwrap()).unwrap();
    eventually("joined", || client.joined());
    client.events();
    let at = Instant::now();
    assert!(rt.block_on(server.goodbye()), "every connection is done");
    assert!(server.players().is_empty());
    let mut why = None;
    eventually("told that the server stopped", || {
        why = client.events().into_iter().find_map(|e| match e {
            larp_net::Event::Disconnected(why) => Some(why),
            _ => None,
        });
        why.is_some()
    });
    assert!(at.elapsed() < Duration::from_secs(5), "{:?}", at.elapsed());
    let why = why.unwrap();
    assert!(why.contains("the server stopped"), "{why}");
    // What the game gives up on.
    for word in ["refused", "kicked", "connected again"] {
        assert!(!why.contains(word), "{why}");
    }
}

// A shared object whose owner reports a non-finite position must not be
// stored: a NaN serializes to JSON null and would make every later Welcome
// undecodable, locking everyone out of the server.
#[test]
fn a_non_finite_object_position_never_blocks_new_joins() {
    let rt = runtime();
    let host = start(&rt);
    let key = || Identity::generate().unwrap().pkcs8().to_vec();
    let (attacker, _ra) = join(&host, 1, &key(), Profile::WAN);
    eventually("attacker joined", || attacker.joined());
    let id = attacker.view().id.unwrap();
    // A place is needed before an object can be shared.
    attacker.send_state(PlayerState { seq: 1, time: 1, ..Default::default() });
    attacker.spawn_object(ObjectKind::Vehicle, 99, [0.; 3], 0.);
    eventually("owner sees its car", || attacker.view().objects.values().any(|o| o.owner == id));
    let car = *attacker.view().objects.iter().find(|(_, o)| o.owner == id).unwrap().0;
    // Push a poisoned object state a few times.
    for seq in 1..=4 {
        attacker.send_object_state(
            car,
            PlayerState { seq, time: seq, pos: [f32::NAN, 0., 0.], vehicle: 99, ..Default::default() },
        );
        thread::sleep(Duration::from_millis(40));
    }
    // The server kept the object's last finite position, not the NaN.
    assert!(
        host.objects().iter().all(|o| o.pos.iter().all(|v| v.is_finite()) && o.heading.is_finite()),
        "a non-finite object position was stored",
    );
    // A newcomer still receives a decodable Welcome and joins.
    let (late, _rl) = join(&host, 2, &key(), Profile::WAN);
    eventually("newcomer joins despite the poisoned object", || late.joined() && late.view().id.is_some());
    drop((attacker, late));
    host.task.abort();
}

#[test]
#[ignore = "40 real clients, two seeded latency profiles; run off-peak"]
fn forty_peers_on_shared_roads() {
    let rt = runtime();
    for leg_ms in [68, 107] {
        let server = start(&rt);
        let peers: Vec<_> = (0..40)
            .map(|i| {
                join(
                    &server,
                    i,
                    Identity::generate().unwrap().pkcs8(),
                    Profile {
                        leg_ms,
                        ..Profile::WAN
                    },
                )
            })
            .collect();
        eventually("40 joined", || server.players().len() == 40);
        for seq in 1..=120 {
            for (i, (c, _)) in peers.iter().enumerate() {
                c.send_state(PlayerState {
                    seq,
                    time: seq * 50,
                    pos: [i as f32, seq as f32, 0.],
                    ..Default::default()
                });
            }
            thread::sleep(Duration::from_millis(50));
        }
        for (i, (c, r)) in peers.iter().enumerate() {
            let v = c.view();
            assert_eq!(v.players.len(), 39);
            assert!(!v.states.is_empty(), "peer {i} saw no motion");
            let (up, down) = r.bytes();
            assert!(up > 0 && down > 0);
            println!(
                "crowd {leg_ms}ms leg peer={i} states={} udp_up={up} udp_down={down}",
                v.states.len()
            );
        }
        drop(peers);
        server.task.abort();
    }
}
