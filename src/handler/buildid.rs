//! GNU build-id capture: read the faulting executable's `NT_GNU_BUILD_ID` at
//! crash time so symbols can be resolved later against a symbol
//! store/debuginfod. Never blocks capture - any parse difficulty yields `None`.
//!
//! We parse only what the build-id needs: the headers (see
//! `crate::handler::elf`) and the `PT_NOTE` segments. No external ELF crate - a
//! crashed process's `/proc/<pid>/exe` is best-effort input, so the reader is
//! small, bounds-checked, has no dependencies, and fails soft.

use std::io::Read;
use std::path::Path;

use crate::handler::elf::{Header, read_u32};

const NT_GNU_BUILD_ID: u32 = 3;
const PT_NOTE: u32 = 4;
const MAX_ELF_PREFIX: u64 = 2 * 1024 * 1024;

/// Read the GNU build-id from an executable path (e.g. `/proc/<pid>/exe`).
/// Returns `None` on any error - build-id is best-effort.
#[must_use]
pub fn build_id_from_path(path: &Path) -> Option<String> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(e) => {
            tracing::debug!(error = %e, path = %path.display(), "opening exe for build-id failed; omitted");
            return None;
        }
    };
    let mut buf = Vec::new();
    if let Err(e) = file.take(MAX_ELF_PREFIX).read_to_end(&mut buf) {
        tracing::debug!(error = %e, path = %path.display(), "reading exe for build-id failed; omitted");
        return None;
    }
    build_id_from_bytes(&buf)
}

/// Parse the GNU build-id out of an ELF image prefix, hex-encoded. `None` if
/// the bytes are not an ELF we can parse or carry no build-id note.
#[must_use]
pub fn build_id_from_bytes(elf: &[u8]) -> Option<String> {
    let header = Header::parse(elf)?;
    for i in 0..header.phnum {
        let segment = header.segment(elf, i)?;
        if segment.kind != PT_NOTE {
            continue;
        }
        let start = usize::try_from(segment.offset).ok()?;
        let len = usize::try_from(segment.file_size).ok()?;
        let notes = elf.get(start..start.checked_add(len)?)?;
        if let Some(id) = scan_notes(notes, header.little_endian) {
            return Some(id);
        }
    }
    None
}

fn scan_notes(notes: &[u8], le: bool) -> Option<String> {
    let mut pos = 0usize;
    while pos + 12 <= notes.len() {
        let namesz = read_u32(notes, pos, le)? as usize;
        let descsz = read_u32(notes, pos + 4, le)? as usize;
        let ntype = read_u32(notes, pos + 8, le)?;

        let name_start = pos + 12;
        let name_end = name_start.checked_add(namesz)?;
        let desc_start = name_start.checked_add(namesz.checked_add(3)? & !3)?;
        let desc_end = desc_start.checked_add(descsz)?;
        if desc_end > notes.len() {
            break;
        }

        if ntype == NT_GNU_BUILD_ID && notes.get(name_start..name_end)?.starts_with(b"GNU") {
            return Some(hex(&notes[desc_start..desc_end]));
        }
        pos = desc_start.checked_add(descsz.checked_add(3)? & !3)?;
    }
    None
}

/// `bytes` as lowercase hex.
pub(crate) fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(char::from(HEX[usize::from(b >> 4)]));
        s.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    s
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::cast_possible_truncation
)]
pub(crate) mod tests {
    use super::*;

    /// ELF class of a synthetic fixture. The 32-bit and 64-bit headers put
    /// `e_phoff`/`e_phentsize`/`e_phnum` and the program-header fields at
    /// different offsets, so each drives a separate branch of the parser.
    #[derive(Clone, Copy)]
    pub(crate) enum ElfClass {
        Elf32,
        Elf64,
    }

    /// The `NT_GNU_BUILD_ID` note: `namesz`, `descsz`, `type`, `"GNU\0"`, then
    /// the description padded to a 4-byte boundary.
    fn build_id_note(desc: &[u8]) -> Vec<u8> {
        let mut note = Vec::new();
        note.extend_from_slice(&4u32.to_le_bytes());
        note.extend_from_slice(&(desc.len() as u32).to_le_bytes());
        note.extend_from_slice(&NT_GNU_BUILD_ID.to_le_bytes());
        note.extend_from_slice(b"GNU\0");
        note.extend_from_slice(desc);
        while note.len() % 4 != 0 {
            note.push(0);
        }
        note
    }

    /// A minimal little-endian ELF carrying exactly one `PT_NOTE` segment with
    /// a GNU build-id in it.
    pub(crate) fn synthetic_elf(class: ElfClass, desc: &[u8]) -> Vec<u8> {
        let note = build_id_note(desc);
        let (ehdr_size, phdr_size) = match class {
            ElfClass::Elf32 => (52usize, 32usize),
            ElfClass::Elf64 => (64usize, 56usize),
        };
        let note_off = ehdr_size + phdr_size;

        let mut elf = vec![0u8; note_off];
        elf[0..4].copy_from_slice(b"\x7fELF");
        elf[4] = match class {
            ElfClass::Elf32 => 1,
            ElfClass::Elf64 => 2,
        };
        elf[5] = 1; // little-endian
        elf[6] = 1; // EV_CURRENT
        elf[16..18].copy_from_slice(&2u16.to_le_bytes()); // e_type = ET_EXEC
        elf[18..20].copy_from_slice(&62u16.to_le_bytes()); // e_machine
        elf[20..24].copy_from_slice(&1u32.to_le_bytes()); // e_version

        let p = ehdr_size;
        match class {
            ElfClass::Elf32 => {
                elf[0x1C..0x20].copy_from_slice(&(ehdr_size as u32).to_le_bytes()); // e_phoff
                elf[0x28..0x2A].copy_from_slice(&(ehdr_size as u16).to_le_bytes()); // e_ehsize
                elf[0x2A..0x2C].copy_from_slice(&(phdr_size as u16).to_le_bytes()); // e_phentsize
                elf[0x2C..0x2E].copy_from_slice(&1u16.to_le_bytes()); // e_phnum

                elf[p..p + 4].copy_from_slice(&PT_NOTE.to_le_bytes());
                elf[p + 4..p + 8].copy_from_slice(&(note_off as u32).to_le_bytes()); // p_offset
                elf[p + 16..p + 20].copy_from_slice(&(note.len() as u32).to_le_bytes()); // p_filesz
            }
            ElfClass::Elf64 => {
                elf[0x20..0x28].copy_from_slice(&(ehdr_size as u64).to_le_bytes()); // e_phoff
                elf[52..54].copy_from_slice(&(ehdr_size as u16).to_le_bytes()); // e_ehsize
                elf[0x36..0x38].copy_from_slice(&(phdr_size as u16).to_le_bytes()); // e_phentsize
                elf[0x38..0x3A].copy_from_slice(&1u16.to_le_bytes()); // e_phnum

                elf[p..p + 4].copy_from_slice(&PT_NOTE.to_le_bytes());
                elf[p + 4..p + 8].copy_from_slice(&4u32.to_le_bytes()); // p_flags
                elf[p + 8..p + 16].copy_from_slice(&(note_off as u64).to_le_bytes()); // p_offset
                elf[p + 32..p + 40].copy_from_slice(&(note.len() as u64).to_le_bytes()); // p_filesz
            }
        }

        elf.extend_from_slice(&note);
        elf
    }

    /// 64-bit fixture, used by `crate::handler::snapshot`'s `/proc` fixture tree.
    pub(crate) fn synthetic_elf_with_build_id(desc: &[u8]) -> Vec<u8> {
        synthetic_elf(ElfClass::Elf64, desc)
    }

    #[test]
    fn extracts_build_id_from_64_and_32_bit_elfs() {
        let desc = [0xde, 0xad, 0xbe, 0xef, 0x01, 0x23];
        for class in [ElfClass::Elf64, ElfClass::Elf32] {
            let elf = synthetic_elf(class, &desc);
            assert_eq!(build_id_from_bytes(&elf).as_deref(), Some("deadbeef0123"));
        }
    }

    #[test]
    fn returns_none_for_non_elf_input() {
        assert_eq!(build_id_from_bytes(b"not an elf at all, really"), None);
        assert_eq!(build_id_from_bytes(&[]), None);
    }

    #[test]
    fn returns_none_when_no_build_id_note_present() {
        // Header and program header intact, note bytes gone: the PT_NOTE
        // segment now points past the end and must not panic on the slice.
        let mut elf = synthetic_elf_with_build_id(&[1, 2, 3, 4]);
        elf.truncate(64 + 56);
        assert_eq!(build_id_from_bytes(&elf), None);
    }

    #[test]
    fn returns_none_for_an_unknown_elf_class_or_endianness() {
        let mut elf = synthetic_elf_with_build_id(&[1, 2, 3, 4]);
        elf[4] = 3; // neither ELFCLASS32 nor ELFCLASS64
        assert_eq!(build_id_from_bytes(&elf), None);

        let mut elf = synthetic_elf_with_build_id(&[1, 2, 3, 4]);
        elf[5] = 9; // neither ELFDATA2LSB nor ELFDATA2MSB
        assert_eq!(build_id_from_bytes(&elf), None);
    }

    #[test]
    fn returns_none_for_a_note_with_huge_sizes() {
        // On a 32-bit target, unchecked offsets would wrap to 0 and repeat
        // the same note forever.
        for (namesz, descsz) in [(u32::MAX, 0), (0xffff_fff1, 0), (4, u32::MAX)] {
            let mut note = Vec::new();
            note.extend_from_slice(&namesz.to_le_bytes());
            note.extend_from_slice(&descsz.to_le_bytes());
            note.extend_from_slice(&1u32.to_le_bytes());
            note.extend_from_slice(b"GNU\0");
            assert_eq!(scan_notes(&note, true), None);
        }
    }
}
