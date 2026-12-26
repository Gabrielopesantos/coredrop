//! A minimal ELF reader: the file header and the program headers, no section
//! headers. The build-id lookup reads an executable with it, and the core
//! drain reads the start of a core to learn the core's full size. The input
//! is best-effort, so every read is bounds-checked and fails soft.

const ET_CORE: u16 = 4;

/// `e_phnum` value that means "more segments than fit here": the real count
/// is in a section header at the end of the file.
const PN_XNUM: u64 = 0xffff;

/// Bytes that hold the file header of both ELF classes.
const HEADER_LEN: usize = 64;

/// The fields of the ELF file header that locate the program headers.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Header {
    is64: bool,
    pub(crate) little_endian: bool,
    file_type: u16,
    phoff: u64,
    phentsize: u64,
    pub(crate) phnum: u64,
}

/// One program header.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Segment {
    pub(crate) kind: u32,
    pub(crate) offset: u64,
    pub(crate) file_size: u64,
}

impl Header {
    /// `None` when `elf` does not start with an ELF header.
    pub(crate) fn parse(elf: &[u8]) -> Option<Self> {
        if elf.len() < HEADER_LEN || &elf[0..4] != b"\x7fELF" {
            return None;
        }
        let is64 = match elf[4] {
            1 => false,
            2 => true,
            _ => return None,
        };
        let le = match elf[5] {
            1 => true,
            2 => false,
            _ => return None,
        };
        let (phoff, phentsize, phnum) = if is64 {
            (
                read_u64(elf, 0x20, le)?,
                read_u16(elf, 0x36, le)?,
                read_u16(elf, 0x38, le)?,
            )
        } else {
            (
                u64::from(read_u32(elf, 0x1C, le)?),
                read_u16(elf, 0x2A, le)?,
                read_u16(elf, 0x2C, le)?,
            )
        };
        Some(Self {
            is64,
            little_endian: le,
            file_type: read_u16(elf, 0x10, le)?,
            phoff,
            phentsize: u64::from(phentsize),
            phnum: u64::from(phnum),
        })
    }

    /// Program header `index`. `None` when it is outside `elf`.
    pub(crate) fn segment(&self, elf: &[u8], index: u64) -> Option<Segment> {
        let le = self.little_endian;
        let at = self.phoff.checked_add(index.checked_mul(self.phentsize)?)?;
        let at = usize::try_from(at).ok()?;
        let (offset, file_size) = if self.is64 {
            (
                read_u64(elf, at.checked_add(8)?, le)?,
                read_u64(elf, at.checked_add(32)?, le)?,
            )
        } else {
            (
                u64::from(read_u32(elf, at.checked_add(4)?, le)?),
                u64::from(read_u32(elf, at.checked_add(16)?, le)?),
            )
        };
        Some(Segment {
            kind: read_u32(elf, at, le)?,
            offset,
            file_size,
        })
    }

    /// Where the program header table ends.
    fn table_end(&self) -> Option<u64> {
        self.phoff
            .checked_add(self.phnum.checked_mul(self.phentsize)?)
    }
}

/// Learns the full size of a core from the first bytes of its stream. The
/// kernel writes the program headers of every segment before any memory, and
/// pads the file up to the end of the last segment. A stream that ends before
/// that point was cut off.
#[derive(Debug, Default)]
pub(crate) struct CoreSizeProbe {
    head: Vec<u8>,
    done: bool,
    size: Option<u64>,
}

impl CoreSizeProbe {
    /// Read the next `chunk` of the stream. It keeps a copy of the headers
    /// only, and only until the size is known.
    pub(crate) fn push(&mut self, mut chunk: &[u8]) {
        while !self.done {
            let Some(needed) = self.needed() else {
                // Not a core this reader understands: the size stays unknown.
                self.finish(None);
                return;
            };
            if self.head.len() >= needed {
                self.finish(core_size(&self.head));
                return;
            }
            if chunk.is_empty() {
                return;
            }
            let (now, rest) = chunk.split_at(chunk.len().min(needed - self.head.len()));
            self.head.extend_from_slice(now);
            chunk = rest;
        }
    }

    /// The core's full size in bytes, or `None` when it is not known.
    pub(crate) fn size(&self) -> Option<u64> {
        self.size
    }

    /// Whether a stream that ended after `read` bytes was cut off: before the
    /// declared size, or inside the headers that declare it.
    pub(crate) fn is_cut_off(&self, read: u64) -> bool {
        match self.size {
            Some(size) => size > read,
            None => !self.done && self.head.starts_with(b"\x7fELF") && self.needed().is_some(),
        }
    }

    /// Bytes from the start of the core that hold all the headers. `None`
    /// when `head` is not the start of a core with a usable header table.
    fn needed(&self) -> Option<usize> {
        if self.head.len() < HEADER_LEN {
            return Some(HEADER_LEN);
        }
        let header = Header::parse(&self.head)?;
        // 65,535 headers of 56 bytes at most, unless the table is not where
        // the kernel puts it: directly after the file header.
        let usable = header.file_type == ET_CORE
            && header.phoff <= HEADER_LEN as u64
            && (1..PN_XNUM).contains(&header.phnum)
            && header.phentsize <= 56;
        let end = usize::try_from(header.table_end()?).ok()?;
        usable.then_some(end.max(HEADER_LEN))
    }

    fn finish(&mut self, size: Option<u64>) {
        self.done = true;
        self.size = size;
        self.head = Vec::new();
    }
}

/// The end of the last segment of the core whose headers are in `head`.
fn core_size(head: &[u8]) -> Option<u64> {
    let header = Header::parse(head)?;
    (0..header.phnum).try_fold(header.table_end()?, |end, i| {
        let segment = header.segment(head, i)?;
        Some(end.max(segment.offset.checked_add(segment.file_size)?))
    })
}

fn read_u16(b: &[u8], o: usize, le: bool) -> Option<u16> {
    let s: [u8; 2] = b.get(o..o.checked_add(2)?)?.try_into().ok()?;
    Some(if le {
        u16::from_le_bytes(s)
    } else {
        u16::from_be_bytes(s)
    })
}

pub(crate) fn read_u32(b: &[u8], o: usize, le: bool) -> Option<u32> {
    let s: [u8; 4] = b.get(o..o.checked_add(4)?)?.try_into().ok()?;
    Some(if le {
        u32::from_le_bytes(s)
    } else {
        u32::from_be_bytes(s)
    })
}

fn read_u64(b: &[u8], o: usize, le: bool) -> Option<u64> {
    let s: [u8; 8] = b.get(o..o.checked_add(8)?)?.try_into().ok()?;
    Some(if le {
        u64::from_le_bytes(s)
    } else {
        u64::from_be_bytes(s)
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::cast_possible_truncation)]
pub(crate) mod tests {
    use super::*;

    /// A 64-bit little-endian core of `size` bytes: the file header, a note
    /// segment, and one memory segment that fills the rest.
    pub(crate) fn synthetic_core(size: usize) -> Vec<u8> {
        const DATA_AT: usize = 4096;
        assert!(size > DATA_AT);
        let mut core = vec![0u8; DATA_AT];
        core[..7].copy_from_slice(b"\x7fELF\x02\x01\x01");
        core[0x10..0x12].copy_from_slice(&ET_CORE.to_le_bytes());
        core[0x20..0x28].copy_from_slice(&64u64.to_le_bytes());
        core[0x36..0x38].copy_from_slice(&56u16.to_le_bytes());
        core[0x38..0x3A].copy_from_slice(&2u16.to_le_bytes());
        for (i, (kind, offset, file_size)) in
            [(4u32, 176u64, 100u64), (1, 4096, (size - DATA_AT) as u64)]
                .into_iter()
                .enumerate()
        {
            let at = 64 + i * 56;
            core[at..at + 4].copy_from_slice(&kind.to_le_bytes());
            core[at + 8..at + 16].copy_from_slice(&offset.to_le_bytes());
            core[at + 32..at + 40].copy_from_slice(&file_size.to_le_bytes());
        }
        core.extend((DATA_AT..size).map(|i| (i % 251) as u8));
        core
    }

    fn probe(core: &[u8], chunk: usize) -> Option<u64> {
        let mut probe = CoreSizeProbe::default();
        for part in core.chunks(chunk) {
            probe.push(part);
        }
        probe.size()
    }

    #[test]
    fn finds_the_core_size_whatever_the_chunk_size() {
        let core = synthetic_core(100_000);
        for chunk in [1, 63, 64, 100, 4096, core.len()] {
            assert_eq!(probe(&core, chunk), Some(100_000), "chunks of {chunk}");
        }
        assert_eq!(
            probe(&core[..176], 50),
            Some(100_000),
            "the headers are enough"
        );
    }

    #[test]
    fn a_stream_that_ends_in_the_headers_is_cut_off() {
        let core = synthetic_core(10_000);
        for (sent, cut_off) in [(10, true), (100, true), (9_999, true), (10_000, false)] {
            let mut probe = CoreSizeProbe::default();
            probe.push(&core[..sent]);
            assert_eq!(probe.is_cut_off(sent as u64), cut_off, "{sent} bytes");
        }
        let mut probe = CoreSizeProbe::default();
        probe.push(b"not a core");
        assert!(!probe.is_cut_off(10));
    }

    #[test]
    fn finds_the_size_of_a_32_bit_big_endian_core() {
        let mut core = vec![0u8; 52 + 32];
        core[..7].copy_from_slice(b"\x7fELF\x01\x02\x01");
        core[0x10..0x12].copy_from_slice(&ET_CORE.to_be_bytes());
        core[0x1C..0x20].copy_from_slice(&52u32.to_be_bytes());
        core[0x2A..0x2C].copy_from_slice(&32u16.to_be_bytes());
        core[0x2C..0x2E].copy_from_slice(&1u16.to_be_bytes());
        core[52 + 4..52 + 8].copy_from_slice(&4096u32.to_be_bytes());
        core[52 + 16..52 + 20].copy_from_slice(&8192u32.to_be_bytes());
        assert_eq!(probe(&core, 7), Some(12_288));
    }

    #[test]
    fn the_size_is_unknown_when_the_headers_do_not_give_it() {
        let core = synthetic_core(10_000);
        assert_eq!(probe(&core[..100], 100), None, "cut in the headers");
        assert_eq!(probe(&[0x5a; 10_000], 4096), None, "not ELF");

        let mut executable = core.clone();
        executable[0x10] = 2;
        assert_eq!(probe(&executable, 4096), None, "not a core");

        let mut many_segments = core.clone();
        many_segments[0x38..0x3A].copy_from_slice(&0xffffu16.to_le_bytes());
        assert_eq!(probe(&many_segments, 4096), None, "PN_XNUM");

        let mut overflow = core;
        overflow[64 + 32..64 + 40].copy_from_slice(&u64::MAX.to_le_bytes());
        assert_eq!(probe(&overflow, 4096), None, "sizes that overflow");
    }
}
