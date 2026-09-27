//! Bounded transient routes. No body buffer, archive, retry, or application parser.
use companion_ingress::{
    Binding, MAX_ATTEMPTS, MAX_LOOKUPS, MAX_TOTAL, Manifest, Packet, decoded_chunk_len,
};
use serde_json::Value;
use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

const DEADLINE: Duration = Duration::from_secs(30);
#[derive(Debug)]
pub enum Effect {
    Send { socket: u64, packet: Packet },
    Close(u64),
}
#[derive(Clone, Copy, PartialEq, Debug)]
enum Phase {
    Opening,
    Ready,
    Chunk(u64),
    Finishing,
    Lookup,
}
struct Route {
    request: Packet,
    manifest: Manifest,
    phase: Phase,
    offset: u64,
    deadline: Instant,
}
#[derive(Default)]
pub struct Router {
    routes: HashMap<String, Route>,
}

impl Router {
    pub fn packet(
        &mut self,
        socket: u64,
        who: Option<&str>,
        value: Value,
        receivers: &[u64],
        now: Instant,
    ) -> Vec<Effect> {
        let packet: Packet = match serde_json::from_value(value) {
            Ok(packet) => packet,
            Err(_) => return vec![Effect::Close(socket)],
        };
        // Presence is answered entirely from the current socket set. Even an
        // invalid probe cannot touch a route named by a supplied binding.
        if packet.why == "probe" {
            return probe(socket, who, &packet, receivers);
        }
        if let Err(reason) = packet.validate() {
            if who == Some("shotgun") {
                if let Some(binding) = &packet.binding {
                    if self.routes.get(&binding.route_id).is_some_and(|r| {
                        r.request.binding.as_ref() == Some(binding) && binding.source == socket
                    }) {
                        return self.end(&binding.route_id.clone(), reason);
                    }
                }
                if companion_ingress::valid_id(&packet.operation_id)
                    && companion_ingress::valid_id(&packet.attempt_id)
                {
                    return vec![reject(socket, &packet, reason)];
                }
            }
            return vec![Effect::Close(socket)];
        }
        match who {
            Some("shotgun") => self.source(socket, packet, receivers, now),
            Some("socialite") => self.reply(socket, packet, now),
            _ => vec![reject(socket, &packet, "unregistered_ingress_peer")],
        }
    }
    fn source(
        &mut self,
        socket: u64,
        mut packet: Packet,
        receivers: &[u64],
        now: Instant,
    ) -> Vec<Effect> {
        if matches!(packet.why.as_str(), "begin" | "lookup") {
            if packet.binding.is_some() {
                return vec![reject(
                    socket,
                    &packet,
                    "begin_or_lookup_requires_fresh_binding",
                )];
            }
            if receivers.len() != 1 {
                return vec![reject(
                    socket,
                    &packet,
                    if receivers.is_empty() {
                        "missing_companion"
                    } else {
                        "ambiguous_companion"
                    },
                )];
            }
            if self.routes.values().any(|r| {
                r.request.binding.as_ref().unwrap().source == socket
                    && r.request.attempt_id == packet.attempt_id
            }) {
                return vec![reject(socket, &packet, "attempt_in_use")];
            }
            let lookup = packet.why == "lookup";
            let manifest = packet.manifest.as_ref().unwrap();
            let existing: Vec<_> = self
                .routes
                .values()
                .filter(|r| (r.phase == Phase::Lookup) == lookup)
                .collect();
            if existing.len() >= if lookup { MAX_LOOKUPS } else { MAX_ATTEMPTS }
                || existing
                    .iter()
                    .filter(|r| r.request.binding.as_ref().unwrap().source == socket)
                    .count()
                    >= 2
                || !lookup
                    && existing.iter().map(|r| r.manifest.bytes).sum::<u64>() + manifest.bytes
                        > MAX_TOTAL
            {
                return vec![reject(socket, &packet, "route_capacity")];
            }
            if !lookup
                && let Some(active) = self.routes.values().find(|r| {
                    r.phase != Phase::Lookup && r.request.operation_id == packet.operation_id
                })
            {
                return vec![reject(
                    socket,
                    &packet,
                    if active.manifest == *manifest {
                        "operation_active"
                    } else {
                        "intent_conflict"
                    },
                )];
            }
            let binding = Binding {
                route_id: uuid::Uuid::new_v4().to_string(),
                source: socket,
                receiver: receivers[0],
            };
            packet.binding = Some(binding.clone());
            self.routes.insert(
                binding.route_id,
                Route {
                    request: packet.clone(),
                    manifest: packet.manifest.clone().unwrap(),
                    phase: if lookup {
                        Phase::Lookup
                    } else {
                        Phase::Opening
                    },
                    offset: 0,
                    deadline: now + DEADLINE,
                },
            );
            return vec![Effect::Send {
                socket: receivers[0],
                packet,
            }];
        }
        let Some(binding) = packet.binding.clone() else {
            return vec![reject(socket, &packet, "missing_binding")];
        };
        let Some(route) = self.routes.get_mut(&binding.route_id) else {
            return vec![reject(socket, &packet, "unknown_attempt")];
        };
        if binding.source != socket
            || route.request.binding.as_ref() != Some(&binding)
            || route.request.operation_id != packet.operation_id
            || route.request.attempt_id != packet.attempt_id
        {
            return vec![reject(socket, &packet, "connection_or_attempt_conflict")];
        }
        let reason = match packet.why.as_str() {
            "chunk" if route.phase == Phase::Ready => {
                let len = decoded_chunk_len(packet.data.as_ref().unwrap()).expect("validated");
                if packet.offset != Some(route.offset) || route.offset + len > route.manifest.bytes
                {
                    Some("offset_or_length_conflict")
                } else {
                    route.phase = Phase::Chunk(route.offset + len);
                    None
                }
            }
            "finish" if route.phase == Phase::Ready && route.offset == route.manifest.bytes => {
                route.phase = Phase::Finishing;
                None
            }
            "abort" => Some("source_abandoned_attempt"),
            _ => Some("phase_or_credit_violation"),
        };
        if let Some(reason) = reason {
            return self.end(&binding.route_id, reason);
        }
        route.deadline = now + DEADLINE;
        vec![Effect::Send {
            socket: binding.receiver,
            packet,
        }]
    }
    fn reply(&mut self, socket: u64, packet: Packet, now: Instant) -> Vec<Effect> {
        let Some(binding) = packet.binding.clone() else {
            return vec![Effect::Close(socket)];
        };
        let Some(route) = self.routes.get_mut(&binding.route_id) else {
            return Vec::new();
        }; // late fenced reply
        if binding.receiver != socket
            || route.request.binding.as_ref() != Some(&binding)
            || route.request.operation_id != packet.operation_id
            || route.request.attempt_id != packet.attempt_id
        {
            return vec![Effect::Close(socket)];
        }
        let mut terminal = false;
        match packet.why.as_str() {
            "ready" if route.phase == Phase::Opening && packet.offset == Some(0) => {
                route.phase = Phase::Ready
            }
            "ack" if matches!(route.phase, Phase::Chunk(end) if packet.offset == Some(end)) => {
                route.offset = packet.offset.unwrap();
                route.phase = Phase::Ready;
            }
            "stored"
                if matches!(
                    route.phase,
                    Phase::Opening | Phase::Finishing | Phase::Lookup
                ) && packet
                    .receipt
                    .as_ref()
                    .is_some_and(|r| r.manifest == route.manifest) =>
            {
                terminal = true
            }
            "unknown" | "receiving" if route.phase == Phase::Lookup => terminal = true,
            "rejected" | "unconfirmed" => terminal = true,
            _ => return vec![Effect::Close(socket)],
        }
        let mut packet = packet;
        if packet.why == "rejected" && route.phase == Phase::Finishing {
            packet.why = "unconfirmed".into();
        }
        route.deadline = now + DEADLINE;
        let mut effects = vec![Effect::Send {
            socket: binding.source,
            packet,
        }];
        if terminal {
            let route = self.routes.remove(&binding.route_id).unwrap();
            if route.phase != Phase::Lookup {
                effects.push(Effect::Send {
                    socket: binding.receiver,
                    packet: route.request.reply("abort"),
                });
            }
        }
        effects
    }
    fn end(&mut self, id: &str, reason: &str) -> Vec<Effect> {
        let Some(route) = self.routes.remove(id) else {
            return Vec::new();
        };
        let binding = route.request.binding.as_ref().unwrap();
        let mut response = route.request.reply(
            if matches!(
                route.phase,
                Phase::Opening | Phase::Finishing | Phase::Lookup
            ) {
                "unconfirmed"
            } else {
                "rejected"
            },
        );
        response.reason = Some(reason.into());
        let mut effects = vec![Effect::Send {
            socket: binding.source,
            packet: response,
        }];
        if route.phase != Phase::Lookup {
            effects.push(Effect::Send {
                socket: binding.receiver,
                packet: route.request.reply("abort"),
            });
        }
        effects
    }
    pub fn disconnected(&mut self, socket: u64) -> Vec<Effect> {
        let ids: Vec<_> = self
            .routes
            .iter()
            .filter(|(_, r)| {
                let b = r.request.binding.as_ref().unwrap();
                b.source == socket || b.receiver == socket
            })
            .map(|(id, _)| id.clone())
            .collect();
        ids.iter()
            .flat_map(|id| self.end(id, "endpoint_disconnected"))
            .collect()
    }
    pub fn expired(&mut self, now: Instant) -> Vec<Effect> {
        let ids: Vec<_> = self
            .routes
            .iter()
            .filter(|(_, r)| r.deadline <= now)
            .map(|(id, _)| id.clone())
            .collect();
        ids.iter()
            .flat_map(|id| self.end(id, "attempt_deadline_elapsed"))
            .collect()
    }
}
fn probe(socket: u64, who: Option<&str>, packet: &Packet, receivers: &[u64]) -> Vec<Effect> {
    if !companion_ingress::valid_id(&packet.operation_id)
        || !companion_ingress::valid_id(&packet.attempt_id)
    {
        return vec![Effect::Close(socket)];
    }
    // Only bounded correlation is echoed, including on malformed probes.
    let request = Packet::new("probe", &packet.operation_id, &packet.attempt_id);
    let reason = packet.validate().err().or_else(|| {
        if who != Some("shotgun") {
            Some("unregistered_ingress_peer")
        } else {
            match receivers.len() {
                0 => Some("missing_companion"),
                1 => None,
                _ => Some("ambiguous_companion"),
            }
        }
    });
    vec![match reason {
        Some(reason) => reject(socket, &request, reason),
        None => Effect::Send {
            socket,
            packet: request.reply("available"),
        },
    }]
}

fn reject(socket: u64, request: &Packet, reason: &str) -> Effect {
    let mut packet = request.reply("rejected");
    packet.reason = Some(reason.into());
    Effect::Send { socket, packet }
}

#[cfg(test)]
mod tests;
