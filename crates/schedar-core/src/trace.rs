//! W3C Trace Context (`traceparent`) parsing, generation, and child span propagation.

use ring::rand::{SecureRandom, SystemRandom};

/// Parsed W3C Trace Context `traceparent` header (`00-<trace-id>-<span-id>-<flags>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceContext {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub trace_flags: u8,
}

impl TraceContext {
    pub fn trace_id_hex(&self) -> String {
        hex::encode(self.trace_id)
    }

    pub fn span_id_hex(&self) -> String {
        hex::encode(self.span_id)
    }

    pub fn format_traceparent(&self) -> String {
        format!(
            "00-{}-{}-{:02x}",
            self.trace_id_hex(),
            self.span_id_hex(),
            self.trace_flags
        )
    }
}

/// Parses a W3C `traceparent` string (`00-<32 hex>-<16 hex>-<2 hex>`).
pub fn parse_traceparent(raw: &str) -> Option<TraceContext> {
    let trimmed = raw.trim();
    let mut parts = trimmed.split('-');
    let version = parts.next()?;
    let trace_hex = parts.next()?;
    let span_hex = parts.next()?;
    let flags_hex = parts.next()?;
    if parts.next().is_some() || version != "00" {
        return None;
    }
    if trace_hex.len() != 32 || span_hex.len() != 16 || flags_hex.len() != 2 {
        return None;
    }

    let trace_bytes = hex::decode(trace_hex).ok()?;
    let span_bytes = hex::decode(span_hex).ok()?;
    let flags_bytes = hex::decode(flags_hex).ok()?;

    let trace_id: [u8; 16] = trace_bytes.try_into().ok()?;
    let span_id: [u8; 8] = span_bytes.try_into().ok()?;
    if trace_id == [0u8; 16] || span_id == [0u8; 8] {
        return None;
    }

    Some(TraceContext {
        trace_id,
        span_id,
        trace_flags: flags_bytes[0],
    })
}

fn fill_non_zero_random(buf: &mut [u8]) {
    let rng = SystemRandom::new();
    let _ = rng.fill(buf);
    if buf.iter().all(|&b| b == 0) {
        buf[buf.len() - 1] = 1;
    }
}

/// Generates a new sampled W3C `traceparent` header.
pub fn generate_traceparent() -> String {
    let mut trace_id = [0u8; 16];
    let mut span_id = [0u8; 8];
    fill_non_zero_random(&mut trace_id);
    fill_non_zero_random(&mut span_id);
    TraceContext {
        trace_id,
        span_id,
        trace_flags: 0x01,
    }
    .format_traceparent()
}

/// Creates a child `traceparent` sharing the parent's `trace_id` (or generates a fresh root).
pub fn child_traceparent(parent: Option<&str>) -> String {
    if let Some(ctx) = parent.and_then(parse_traceparent) {
        let mut span_id = [0u8; 8];
        fill_non_zero_random(&mut span_id);
        TraceContext {
            trace_id: ctx.trace_id,
            span_id,
            trace_flags: ctx.trace_flags,
        }
        .format_traceparent()
    } else {
        generate_traceparent()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_generate_and_child_roundtrip() {
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let ctx = parse_traceparent(tp).unwrap();
        assert_eq!(ctx.format_traceparent(), tp);

        let child = child_traceparent(Some(tp));
        let child_ctx = parse_traceparent(&child).unwrap();
        assert_eq!(child_ctx.trace_id, ctx.trace_id);
        assert_ne!(child_ctx.span_id, ctx.span_id);
        assert_eq!(child_ctx.trace_flags, 0x01);

        let root = generate_traceparent();
        assert!(parse_traceparent(&root).is_some());

        assert!(
            parse_traceparent("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").is_none()
        );
        assert!(
            parse_traceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01").is_none()
        );
    }
}
