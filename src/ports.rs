use std::net::TcpListener;

use anyhow::{bail, Context, Result};
use serde::Serialize;

pub const DEFAULT_RANGE: &str = "20000-20999";
pub const DEFAULT_BLOCK_SIZE: u16 = 8;

/// Returns the host OS ephemeral TCP port range `(start, end)`.
pub fn ephemeral_port_range() -> (u16, u16) {
    #[cfg(target_os = "linux")]
    {
        if let Ok(text) = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range") {
            let mut parts = text.split_whitespace();
            if let (Some(a), Some(b)) = (parts.next(), parts.next()) {
                if let (Ok(start), Ok(end)) = (a.parse::<u16>(), b.parse::<u16>()) {
                    if start <= end {
                        return (start, end);
                    }
                }
            }
        }
        (32768, 60999)
    }
    #[cfg(not(target_os = "linux"))]
    {
        (49152, 65535)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PortRange {
    pub start: u16,
    pub end: u16,
    pub block_size: u16,
}

impl Default for PortRange {
    fn default() -> Self {
        Self {
            start: 20000,
            end: 20999,
            block_size: DEFAULT_BLOCK_SIZE,
        }
    }
}

impl PortRange {
    /// Returns the OS ephemeral range if this managed port range overlaps it.
    pub fn overlaps_ephemeral(&self) -> Option<(u16, u16)> {
        let (eph_start, eph_end) = ephemeral_port_range();
        if self.start <= eph_end && eph_start <= self.end {
            Some((eph_start, eph_end))
        } else {
            None
        }
    }
    pub fn from_env() -> Result<Self> {
        let range =
            std::env::var("NEOSCO_PORT_RANGE").unwrap_or_else(|_| DEFAULT_RANGE.to_string());
        let block_size = std::env::var("NEOSCO_PORT_BLOCK_SIZE")
            .ok()
            .map(|value| value.parse::<u16>())
            .transpose()
            .context("NEOSCO_PORT_BLOCK_SIZE must be a number")?
            .unwrap_or(DEFAULT_BLOCK_SIZE);
        Self::parse(&range, block_size)
    }

    pub fn parse(range: &str, block_size: u16) -> Result<Self> {
        let (start, end) = range
            .split_once('-')
            .ok_or_else(|| anyhow::anyhow!("port range must look like 41000-41999"))?;
        let start: u16 = start
            .trim()
            .parse()
            .context("port range start must be a number")?;
        let end: u16 = end
            .trim()
            .parse()
            .context("port range end must be a number")?;
        if start == 0 || end < start {
            bail!("port range {start}-{end} is invalid");
        }
        if block_size == 0 {
            bail!("port block size must be greater than zero");
        }
        if u32::from(end) - u32::from(start) + 1 < u32::from(block_size) {
            bail!("port range {start}-{end} is smaller than block size {block_size}");
        }
        Ok(Self {
            start,
            end,
            block_size,
        })
    }

    pub fn block_end(&self, base: u16) -> Result<u16> {
        self.validate_base(base)?;
        Ok(base + self.block_size - 1)
    }

    pub fn validate_base(&self, base: u16) -> Result<()> {
        if base < self.start || base > self.end {
            bail!(
                "port block base {base} is outside {}-{}",
                self.start,
                self.end
            );
        }
        let end = u32::from(base) + u32::from(self.block_size) - 1;
        if end > u32::from(self.end) {
            bail!(
                "port block {base}-{end} exceeds the range {}-{}",
                self.start,
                self.end
            );
        }
        if (u32::from(base) - u32::from(self.start)) % u32::from(self.block_size) != 0 {
            bail!(
                "port block base {base} is not aligned to block size {} (first block is {})",
                self.block_size,
                self.start
            );
        }
        Ok(())
    }

    pub fn blocks(&self) -> Vec<u16> {
        let mut blocks = Vec::new();
        let mut base = self.start;
        while let Ok(end) = self.block_end(base) {
            blocks.push(base);
            if end == self.end {
                break;
            }
            base = end + 1;
        }
        blocks
    }
}

/// True when a listener can be bound on loopback.
pub fn port_available(port: u16) -> bool {
    TcpListener::bind(("127.0.0.1", port)).is_ok()
}

pub fn block_conflicts(base: u16, block_size: u16) -> Vec<u16> {
    (base..base.saturating_add(block_size))
        .filter(|port| !port_available(*port))
        .collect()
}

/// Picks the first free block. `used_bases` are blocks owned by other
/// environments; `requested` is an explicit block from the operator.
pub fn allocate_block(
    range: &PortRange,
    used_bases: &[u16],
    requested: Option<u16>,
) -> Result<u16> {
    let overlaps = |base: u16| -> Option<u16> {
        used_bases.iter().copied().find(|used| {
            let used_end = used.saturating_add(range.block_size - 1);
            let end = base.saturating_add(range.block_size - 1);
            base <= used_end && *used <= end
        })
    };

    if let Some(base) = requested {
        range.validate_base(base)?;
        if let Some(used) = overlaps(base) {
            bail!(
                "port block {base}-{} overlaps environment block {used}-{}. Run `neosco-launcher port list`.",
                range.block_end(base)?,
                used.saturating_add(range.block_size - 1)
            );
        }
        let conflicts = block_conflicts(base, range.block_size);
        if !conflicts.is_empty() {
            bail!(
                "port block {base}-{} has ports already in use: {}. Run `neosco-launcher port check --base {base}`.",
                range.block_end(base)?,
                conflicts
                    .iter()
                    .map(u16::to_string)
                    .collect::<Vec<_>>()
                    .join(",")
            );
        }
        return Ok(base);
    }

    for base in range.blocks() {
        if overlaps(base).is_some() {
            continue;
        }
        if block_conflicts(base, range.block_size).is_empty() {
            return Ok(base);
        }
    }
    bail!(
        "no free port block in {}-{} (block size {}). Run `neosco-launcher port list`.",
        range.start,
        range.end,
        range.block_size
    )
}

/// Picks a free port inside an environment block. `preferred` is the port the
/// component used before, so restarts keep the same port when possible.
/// Honors an already-persisted `base` even if `NEOSCO_PORT_RANGE` changed later.
pub fn allocate_port(
    range: &PortRange,
    base: u16,
    used_ports: &[u16],
    preferred: Option<u16>,
) -> Result<u16> {
    let end = match range.block_end(base) {
        Ok(end) => end,
        Err(_) => base
            .checked_add(range.block_size.saturating_sub(1))
            .ok_or_else(|| anyhow::anyhow!("port block base {base} overflows u16"))?,
    };
    if let Some(port) = preferred {
        if (base..=end).contains(&port) && !used_ports.contains(&port) && port_available(port) {
            return Ok(port);
        }
    }
    for port in base..=end {
        if used_ports.contains(&port) {
            continue;
        }
        if port_available(port) {
            return Ok(port);
        }
    }
    bail!(
        "no free port in block {base}-{end}. Stop the conflicting process or run `neosco-launcher port set --slug <slug> --base <base>`."
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_aligns_blocks() {
        let range = PortRange::parse("41000-41999", 8).unwrap();
        assert_eq!(range.blocks().first(), Some(&41000));
        assert!(range.validate_base(41008).is_ok());
        assert!(range.validate_base(41004).is_err());
        assert!(range.validate_base(41992).is_ok());
        assert!(range.validate_base(41996).is_err());
        assert!(range.validate_base(41999).is_err());
        assert_eq!(range.block_end(41000).unwrap(), 41007);
    }

    #[test]
    fn skips_used_and_overlapping_blocks() {
        let range = PortRange::parse("41000-41999", 8).unwrap();
        let first = allocate_block(&range, &[], None).unwrap();
        let second = allocate_block(&range, &[first], None).unwrap();
        assert_ne!(second, first);
        assert!(second >= first + range.block_size);
        assert!(allocate_block(&range, &[first], Some(first)).is_err());
        assert!(allocate_block(&range, &[first], Some(second)).is_ok());
        assert!(allocate_block(&range, &[first], Some(first + range.block_size - 1)).is_err());
    }

    #[test]
    fn detects_active_listeners() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        assert!(!port_available(port));
    }

    #[test]
    fn allocates_inside_a_block() {
        let range = PortRange::parse("41000-41999", 8).unwrap();
        let base = allocate_block(&range, &[], None).unwrap();
        let free = allocate_port(&range, base, &[], None).unwrap();
        assert!((base..=base + 7).contains(&free));
        let next = allocate_port(&range, base, &[free], None).unwrap();
        assert_ne!(next, free);
        assert!((base..=base + 7).contains(&next));
    }
}
