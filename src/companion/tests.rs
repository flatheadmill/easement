use super::*;
use companion_ingress::{MAX_BYTES, Receipt};
use serde_json::json;

fn begin(op: &str, bytes: u64) -> Packet {
    let mut packet = Packet::new("begin", op, &format!("attempt-{op}"));
    packet.manifest = Some(Manifest {
        version: 1,
        kind: "image".into(),
        bytes,
        sha256: "a".repeat(64),
        provenance: json!({"review":"unit"}),
    });
    packet
}
fn send(router: &mut Router, socket: u64, packet: Packet, now: Instant) -> Vec<Effect> {
    router.packet(
        socket,
        Some(if socket == 9 { "socialite" } else { "shotgun" }),
        serde_json::to_value(packet).unwrap(),
        &[9],
        now,
    )
}
fn sent(effects: &[Effect]) -> &Packet {
    match &effects[0] {
        Effect::Send { packet, .. } => packet,
        _ => panic!("not a packet: {effects:?}"),
    }
}
fn ready(router: &mut Router, request: &Packet, now: Instant) -> Packet {
    let mut reply = request.reply("ready");
    reply.offset = Some(0);
    sent(&send(router, 9, reply, now)).clone()
}

#[test]
fn credit_is_per_operation_and_lookup_grants_none() {
    let now = Instant::now();
    let mut router = Router::default();
    let first = sent(&send(&mut router, 1, begin("first", 4), now)).clone();
    ready(&mut router, &first, now);
    let second = sent(&send(&mut router, 1, begin("second", 0), now)).clone();
    ready(&mut router, &second, now);
    let mut chunk = first.reply("chunk");
    chunk.offset = Some(0);
    chunk.data = Some("YQ==".into());
    send(&mut router, 1, chunk.clone(), now); // hold acknowledgement
    let mut lookup = begin("lookup", 0);
    lookup.why = "lookup".into();
    let lookup = sent(&send(&mut router, 1, lookup, now)).clone();
    let answer = sent(&send(&mut router, 9, lookup.reply("unknown"), now)).clone();
    assert_eq!(answer.why, "unknown");
    assert!(answer.offset.is_none());
    assert_eq!(
        sent(&send(&mut router, 1, second.reply("finish"), now)).why,
        "finish"
    );
    let mut stored = second.reply("stored");
    stored.receipt = Some(Receipt {
        version: 1,
        operation_id: "second".into(),
        manifest: second.manifest.clone().unwrap(),
        recorded_at_ms: 0,
    });
    assert_eq!(sent(&send(&mut router, 9, stored, now)).why, "stored");
    assert_eq!(
        sent(&send(&mut router, 1, chunk, now)).reason.as_deref(),
        Some("phase_or_credit_violation")
    );
    assert!(router.routes.is_empty());
}

#[test]
fn fresh_physical_connections_have_no_old_authority() {
    let now = Instant::now();
    let mut router = Router::default();
    let request = sent(&send(&mut router, 1, begin("old", 0), now)).clone();
    ready(&mut router, &request, now);
    assert_eq!(
        sent(&send(&mut router, 2, request.reply("finish"), now))
            .reason
            .as_deref(),
        Some("connection_or_attempt_conflict")
    );
    let mut reply = request.reply("ready");
    reply.offset = Some(0);
    let effects = router.packet(
        10,
        Some("socialite"),
        serde_json::to_value(reply).unwrap(),
        &[10],
        now,
    );
    assert!(matches!(effects[0], Effect::Close(10)));
    send(&mut router, 1, request.reply("finish"), now);
    assert_eq!(sent(&router.disconnected(9)).why, "unconfirmed");
    assert!(send(&mut router, 9, request.reply("unknown"), now).is_empty());
}

#[test]
fn deadlines_reap_metadata_without_claiming_commit_failure() {
    let now = Instant::now();
    let mut router = Router::default();
    send(&mut router, 1, begin("opening", 0), now);
    let effects = router.expired(now + DEADLINE);
    assert_eq!(sent(&effects).why, "unconfirmed");
    assert!(router.routes.is_empty());
}

#[test]
fn changed_intent_and_capacity_are_explicit() {
    let now = Instant::now();
    let mut router = Router::default();
    send(&mut router, 1, begin("first", MAX_BYTES), now);
    let mut changed = begin("first", 1);
    changed.attempt_id = "new-attempt".into();
    assert_eq!(
        sent(&send(&mut router, 2, changed, now)).reason.as_deref(),
        Some("intent_conflict")
    );
    send(&mut router, 1, begin("second", MAX_BYTES), now);
    assert_eq!(
        sent(&send(&mut router, 1, begin("third", MAX_BYTES), now))
            .reason
            .as_deref(),
        Some("route_capacity")
    );
    send(&mut router, 2, begin("third", MAX_BYTES), now);
    send(&mut router, 2, begin("fourth", MAX_BYTES), now);
    assert_eq!(
        sent(&send(&mut router, 3, begin("fifth", 0), now))
            .reason
            .as_deref(),
        Some("route_capacity")
    );
}

#[test]
fn wire_bounds_canonical_base64_and_preflight() {
    for data in ["", "YQ", "YR==", "YQ=", "!!!!", "====", "YQ==AAAA"] {
        assert!(decoded_chunk_len(data).is_err(), "{data}");
    }
    assert_eq!(decoded_chunk_len("YQ=="), Ok(1));
    assert!(decoded_chunk_len(&"A".repeat(100_000)).is_err());
    let huge = json!({"what":"companion_ingress","data":"A".repeat(companion_ingress::MAX_PACKET)})
        .to_string();
    assert!(companion_ingress::preflight(&huge).is_err());
    assert!(companion_ingress::preflight(&huge.replace("companion_ingress", "tool")).is_ok());
    let mut oversized = begin("large", MAX_BYTES + 1);
    assert!(oversized.validate().is_err());
    oversized.manifest.as_mut().unwrap().bytes = 1;
    oversized.manifest.as_mut().unwrap().provenance =
        json!({"large":"x".repeat(companion_ingress::MAX_MANIFEST)});
    assert!(oversized.validate().is_err());
}

#[test]
fn probe_is_correlated_route_free_and_requires_a_registered_source() {
    let now = Instant::now();
    let mut router = Router::default();
    let request = Packet::new("probe", "presence-request", "fresh-correlation");
    for (who, receivers, why, reason) in [
        (Some("shotgun"), vec![9], "available", None),
        (
            Some("shotgun"),
            vec![],
            "rejected",
            Some("missing_companion"),
        ),
        (
            Some("shotgun"),
            vec![9, 10],
            "rejected",
            Some("ambiguous_companion"),
        ),
        (None, vec![9], "rejected", Some("unregistered_ingress_peer")),
        (
            Some("observer"),
            vec![9],
            "rejected",
            Some("unregistered_ingress_peer"),
        ),
        (
            Some("socialite"),
            vec![9],
            "rejected",
            Some("unregistered_ingress_peer"),
        ),
    ] {
        let effects = router.packet(
            1,
            who,
            serde_json::to_value(&request).unwrap(),
            &receivers,
            now,
        );
        assert_eq!(effects.len(), 1);
        assert!(matches!(effects[0], Effect::Send { socket: 1, .. }));
        let mut expected = request.reply(why);
        expected.reason = reason.map(str::to_owned);
        assert_eq!(
            serde_json::to_value(sent(&effects)).unwrap(),
            serde_json::to_value(expected).unwrap()
        );
        assert!(router.routes.is_empty());
    }
    // The companion can disappear immediately after an available response.
    assert!(router.disconnected(9).is_empty());
    let effects = router.packet(
        1,
        Some("shotgun"),
        serde_json::to_value(begin("later", 0)).unwrap(),
        &[],
        now,
    );
    assert_eq!(sent(&effects).reason.as_deref(), Some("missing_companion"));
    assert!(router.routes.is_empty());
}

#[test]
fn probe_neither_consumes_capacity_nor_changes_existing_routes() {
    let now = Instant::now();
    let mut router = Router::default();
    for (source, operation) in [(1, "first"), (1, "second"), (2, "third"), (2, "fourth")] {
        send(&mut router, source, begin(operation, MAX_BYTES), now);
    }
    assert_eq!(router.routes.len(), MAX_ATTEMPTS);
    for index in 0..MAX_LOOKUPS + MAX_ATTEMPTS {
        let request = Packet::new("probe", "presence", &format!("fresh-{index}"));
        let effects = send(&mut router, 1, request, now + Duration::from_secs(5));
        assert_eq!(effects.len(), 1);
        assert_eq!(sent(&effects).why, "available");
    }
    assert_eq!(router.routes.len(), MAX_ATTEMPTS);
    assert!(
        router
            .routes
            .values()
            .all(|r| r.phase == Phase::Opening && r.deadline == now + DEADLINE)
    );
}

#[test]
fn probe_fields_and_ids_are_bounded_and_cannot_cancel_a_bound_attempt() {
    let now = Instant::now();
    let mut router = Router::default();
    let live = sent(&send(&mut router, 1, begin("live", 0), now)).clone();
    let request = Packet::new("probe", "presence", "fresh");
    let value = serde_json::to_value(&request).unwrap();
    for (key, extra) in [
        ("binding", serde_json::to_value(&live.binding).unwrap()),
        ("manifest", serde_json::to_value(&live.manifest).unwrap()),
        ("offset", json!(0)),
        ("data", json!("YQ==")),
        (
            "receipt",
            json!({"version":1,"operation_id":"presence","manifest":live.manifest,"recorded_at_ms":0}),
        ),
        ("reason", json!("extra")),
    ] {
        let mut invalid = value.clone();
        invalid[key] = extra;
        assert!(Packet::parse(&invalid.to_string()).is_err());
        let effects = router.packet(1, Some("shotgun"), invalid, &[9], now);
        assert_eq!(effects.len(), 1);
        assert_eq!(sent(&effects).why, "rejected");
        assert!(sent(&effects).binding.is_none());
        assert_eq!(router.routes.len(), 1);
    }
    for key in ["operation_id", "attempt_id"] {
        let mut invalid = value.clone();
        invalid[key] = json!("x".repeat(65));
        assert!(Packet::parse(&invalid.to_string()).is_err());
        assert!(matches!(
            router.packet(1, Some("shotgun"), invalid, &[9], now)[0],
            Effect::Close(1)
        ));
        assert_eq!(router.routes.len(), 1);
    }
    let mut available = request.reply("available");
    available.binding = live.binding;
    assert!(available.validate().is_err());
}
