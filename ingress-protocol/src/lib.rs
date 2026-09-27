//! Prototype wire contract. No application parsing, routing, or persistence.
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const FAMILY: &str = "companion_ingress";
pub const MAX_PACKET: usize = 96 * 1024;
pub const MAX_MANIFEST: usize = 8 * 1024;
pub const MAX_CHUNK: u64 = 64 * 1024;
pub const MAX_BYTES: u64 = 2 * 1024 * 1024;
pub const MAX_TOTAL: u64 = 8 * 1024 * 1024;
pub const MAX_ATTEMPTS: usize = 4;
pub const MAX_LOOKUPS: usize = 8;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub version: u32,
    pub kind: String,
    pub bytes: u64,
    pub sha256: String,
    pub provenance: Value,
}
impl Manifest {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.version != 1
            || !valid_id(&self.kind)
            || self.bytes > MAX_BYTES
            || !valid_digest(&self.sha256)
            || !self.provenance.is_object()
            || serde_json::to_vec(self).map_or(true, |v| v.len() > MAX_MANIFEST)
        {
            return Err("invalid_or_oversized_manifest");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub route_id: String,
    pub source: u64,
    pub receiver: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub version: u32,
    pub operation_id: String,
    pub manifest: Manifest,
    // Receipt preparation time, never an assertion of the later sync instant.
    pub recorded_at_ms: u64,
}
impl Receipt {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.version != 1 || !valid_id(&self.operation_id) {
            return Err("invalid_receipt");
        }
        self.manifest.validate()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Packet {
    pub what: String,
    pub why: String,
    pub operation_id: String,
    pub attempt_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<Binding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest: Option<Manifest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<Receipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}
impl Packet {
    pub fn new(why: &str, operation: &str, attempt: &str) -> Self {
        Self {
            what: FAMILY.into(),
            why: why.into(),
            operation_id: operation.into(),
            attempt_id: attempt.into(),
            binding: None,
            manifest: None,
            offset: None,
            data: None,
            receipt: None,
            reason: None,
        }
    }
    pub fn reply(&self, why: &str) -> Self {
        let mut packet = Self::new(why, &self.operation_id, &self.attempt_id);
        packet.binding = self.binding.clone();
        packet
    }
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.what != FAMILY
            || !valid_id(&self.operation_id)
            || !valid_id(&self.attempt_id)
            || self
                .binding
                .as_ref()
                .is_some_and(|b| !valid_id(&b.route_id))
            || serde_json::to_vec(self).map_or(true, |v| v.len() > MAX_PACKET)
        {
            return Err("invalid_envelope");
        }
        // Each verb has an exact field set. Null optional fields have no meaning.
        let mask = (
            self.manifest.is_some(),
            self.offset.is_some(),
            self.data.is_some(),
            self.receipt.is_some(),
            self.reason.is_some(),
        );
        let expected = match self.why.as_str() {
            "begin" | "lookup" => (true, false, false, false, false),
            "chunk" => (false, true, true, false, false),
            "finish" | "abort" | "unknown" | "receiving" | "probe" | "available" => {
                (false, false, false, false, false)
            }
            "ready" | "ack" => (false, true, false, false, false),
            "stored" => (false, false, false, true, false),
            "rejected" | "unconfirmed" => (false, false, false, false, true),
            _ => return Err("unknown_verb"),
        };
        if mask != expected
            || matches!(self.why.as_str(), "probe" | "available") && self.binding.is_some()
        {
            return Err("invalid_fields");
        }
        if let Some(m) = &self.manifest {
            m.validate()?;
        }
        if let Some(data) = &self.data {
            decoded_chunk_len(data)?;
        }
        if self.offset.is_some_and(|n| n > MAX_BYTES) {
            return Err("invalid_offset");
        }
        if let Some(receipt) = &self.receipt {
            receipt.validate()?;
            if receipt.operation_id != self.operation_id {
                return Err("receipt_operation_conflict");
            }
        }
        if self
            .reason
            .as_ref()
            .is_some_and(|r| r.is_empty() || r.len() > 128)
        {
            return Err("invalid_reason");
        }
        Ok(())
    }
    pub fn parse(text: &str) -> Result<Self, &'static str> {
        if text.len() > MAX_PACKET {
            return Err("envelope_too_large");
        }
        let packet: Self = serde_json::from_str(text).map_err(|_| "invalid_envelope")?;
        packet.validate()?;
        Ok(packet)
    }
}

pub fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
pub fn valid_digest(id: &str) -> bool {
    id.len() == 64
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Canonical padded base64, with no decoded allocation in Easement.
pub fn decoded_chunk_len(data: &str) -> Result<u64, &'static str> {
    let bytes = data.as_bytes();
    if bytes.is_empty()
        || !bytes.len().is_multiple_of(4)
        || bytes.len() > (MAX_CHUNK as usize).div_ceil(3) * 4
    {
        return Err("invalid_chunk");
    }
    let padding = bytes.iter().rev().take_while(|b| **b == b'=').count();
    if padding > 2 {
        return Err("invalid_base64");
    }
    let digit = |b| match b {
        b'A'..=b'Z' => Some(b - b'A'),
        b'a'..=b'z' => Some(b - b'a' + 26),
        b'0'..=b'9' => Some(b - b'0' + 52),
        b'+' => Some(62),
        b'/' => Some(63),
        _ => None,
    };
    if bytes[..bytes.len() - padding]
        .iter()
        .any(|b| digit(*b).is_none())
    {
        return Err("invalid_base64");
    }
    let last = digit(bytes[bytes.len() - padding - 1]).ok_or("invalid_base64")?;
    if padding == 1 && last & 3 != 0 || padding == 2 && last & 15 != 0 {
        return Err("noncanonical_base64");
    }
    let length = (bytes.len() / 4 * 3 - padding) as u64;
    if length > MAX_CHUNK {
        return Err("chunk_too_large");
    }
    Ok(length)
}

/// Skip payload values when identifying an oversized companion envelope.
/// Ordinary traffic keeps its existing limits and existing decoder.
pub fn preflight(text: &str) -> Result<(), &'static str> {
    if text.len() > MAX_PACKET {
        #[derive(Deserialize)]
        struct Header {
            what: String,
        }
        let header: Header = serde_json::from_str(text).map_err(|_| "invalid_envelope")?;
        if header.what == FAMILY {
            return Err("companion_envelope_too_large");
        }
    }
    Ok(())
}
