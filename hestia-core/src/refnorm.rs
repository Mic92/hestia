//! Reference normalization.
//!
//! Store paths embed the 32-char base32 hashes of their references (and
//! their own self-reference) in file contents. When a dependency is
//! rebuilt its hash changes, so every chunk covering an occurrence churns
//! even when nothing else changed, defeating cross-rebuild chunk dedup.
//!
//! v2 rewrites those occurrences to zeros before chunking, so the stored
//! chunk is identical across rebuilds, and records each occurrence in a
//! per-file position table ([`Rewrite`]). [`RefTable::restore`] copies the
//! real hash back on NAR reassembly. The hashes come from the path's
//! `references` (already in the `PathEntry`); a reference's index is its
//! position in the sorted, deduplicated set, so write and read derive
//! identical indices from the same list.

use aho_corasick::{AhoCorasick, MatchKind};
#[cfg(test)]
use bytes::Bytes;

use crate::manifest::{Rewrite, StorePath};

/// Length of a base32-encoded store path hash.
pub const HASH_LEN: usize = 32;

/// Written over a reference occurrence; the value is irrelevant (the
/// position table restores the real bytes), zeros compress best.
const SENTINEL: [u8; HASH_LEN] = [0u8; HASH_LEN];

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("rewrite references index {index} but the path has {len} references")]
    IndexOutOfRange { index: usize, len: usize },

    #[error("rewrite at offset {offset} does not fit in {len}-byte file content")]
    OffsetOutOfRange { offset: usize, len: usize },
}

/// Sorted, deduplicated reference hashes for one path, plus an
/// Aho-Corasick automaton over them. The vector position is the
/// [`Rewrite::ref_index`]; the automaton's pattern id equals that position,
/// since patterns are added in the same sorted order.
#[derive(Debug, Clone)]
pub struct RefTable {
    hashes: Vec<[u8; HASH_LEN]>,
    /// Aho-Corasick automaton over the hashes, built on first use:
    /// only the write side scans, and the read side (`restore`) builds a
    /// RefTable per served path, so paying the build cost there would be
    /// pure waste.
    scanner: std::sync::OnceLock<AhoCorasick>,
}

impl RefTable {
    pub fn new(references: &[StorePath]) -> Self {
        let mut hashes: Vec<[u8; HASH_LEN]> = references
            .iter()
            .map(|path| {
                let text = path.hash().to_string();
                debug_assert_eq!(text.len(), HASH_LEN);
                let mut buf = [0u8; HASH_LEN];
                buf.copy_from_slice(text.as_bytes());
                buf
            })
            .collect();
        hashes.sort_unstable();
        hashes.dedup();

        Self {
            hashes,
            scanner: std::sync::OnceLock::new(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// Replace the reference hashes in one segment of a file with the
    /// sentinel and append their positions to `rewrites`.
    ///
    /// A file is normalized front to back, with the same `rewrites`
    /// throughout. `data` starts at `offset` of the file: the segment of
    /// `len` bytes, and the next `HASH_LEN - 1` bytes unless the file ends
    /// before, to find a hash that begins in this segment and ends in the
    /// next. Those bytes must be carried over to the next call as this one
    /// leaves them. The result does not depend on where the segments end.
    pub fn normalize_segment(
        &self,
        data: &mut [u8],
        offset: u64,
        len: usize,
        rewrites: &mut Vec<Rewrite>,
    ) {
        if self.hashes.is_empty() {
            return;
        }
        let scanner = self.scanner.get_or_init(|| {
            // All patterns are hash-length, so LeftmostLongest yields the
            // non-overlapping matches restore expects; its SIMD prefilter
            // skips the long non-matching runs of file content.
            AhoCorasick::builder()
                .match_kind(MatchKind::LeftmostLongest)
                .build(&self.hashes)
                .expect("aho-corasick build over fixed-length hashes")
        });
        // Matches do not overlap, also not across segments.
        let start = rewrites.last().map_or(0, |last| {
            (last.offset + HASH_LEN as u64).saturating_sub(offset) as usize
        });
        let known = rewrites.len();
        rewrites.extend(
            scanner
                .find_iter(&data[start..])
                .map(|m| (start + m.start(), m.pattern().as_u32()))
                .take_while(|(position, _)| *position < len)
                .map(|(position, ref_index)| Rewrite {
                    offset: offset + position as u64,
                    ref_index,
                }),
        );
        for rewrite in &rewrites[known..] {
            let position = (rewrite.offset - offset) as usize;
            data[position..position + HASH_LEN].copy_from_slice(&SENTINEL);
        }
    }

    /// [`Self::normalize_segment`] for content that is in memory as a whole.
    #[cfg(test)]
    pub fn normalize(&self, data: &[u8]) -> (Bytes, Vec<Rewrite>) {
        let mut data = data.to_vec();
        let len = data.len();
        let mut rewrites = Vec::new();
        self.normalize_segment(&mut data, 0, len, &mut rewrites);
        (Bytes::from(data), rewrites)
    }

    /// Undo [`Self::normalize_segment`]: copy each recorded reference hash
    /// back into the concatenated (normalized) file content.
    pub fn restore(&self, data: &mut [u8], rewrites: &[Rewrite]) -> Result<(), Error> {
        for rewrite in rewrites {
            let index = rewrite.ref_index as usize;
            let hash = self.hashes.get(index).ok_or(Error::IndexOutOfRange {
                index,
                len: self.hashes.len(),
            })?;
            let offset = rewrite.offset as usize;
            let end = offset
                .checked_add(HASH_LEN)
                .filter(|&end| end <= data.len())
                .ok_or(Error::OffsetOutOfRange {
                    offset,
                    len: data.len(),
                })?;
            data[offset..end].copy_from_slice(hash);
        }
        Ok(())
    }

    /// Hand `data`, the normalized content at `offset` of a file, to `sink`
    /// with the references restored. `rewrites` is the table of the whole
    /// file; an occurrence may reach beyond either end of `data`.
    pub fn restored_pieces(
        &self,
        data: &[u8],
        offset: u64,
        rewrites: &[Rewrite],
        mut sink: impl FnMut(&[u8]),
    ) -> Result<(), Error> {
        const LEN: u64 = HASH_LEN as u64;
        let end = offset + data.len() as u64;
        let first = rewrites.partition_point(|rewrite| rewrite.offset + LEN <= offset);
        let mut done = offset;
        for rewrite in rewrites[first..].iter().take_while(|r| r.offset < end) {
            let index = rewrite.ref_index as usize;
            let hash = self.hashes.get(index).ok_or(Error::IndexOutOfRange {
                index,
                len: self.hashes.len(),
            })?;
            let from = rewrite.offset.max(offset);
            let to = (rewrite.offset + LEN).min(end);
            sink(&data[(done - offset) as usize..(from - offset) as usize]);
            sink(&hash[(from - rewrite.offset) as usize..(to - rewrite.offset) as usize]);
            done = to;
        }
        sink(&data[(done - offset) as usize..]);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store_path(hash32: &str, name: &str) -> StorePath {
        format!("{hash32}-{name}")
            .parse()
            .expect("valid store path")
    }

    const GLIBC_A: &str = "0d71ygfwbmy1xjlbj1v027dfmy9cjm9c";
    const GLIBC_B: &str = "1a2b3c4d5f6g7h8j9k0lmnpqrsvwxyz1";
    const SELF: &str = "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz";

    fn contains(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    #[test]
    fn round_trip_restores_original() {
        let refs = vec![
            store_path(GLIBC_A, "glibc-2.40"),
            store_path(SELF, "hello-1.0"),
        ];
        let table = RefTable::new(&refs);

        let mut content = b"prefix ".to_vec();
        content.extend_from_slice(GLIBC_A.as_bytes());
        content.extend_from_slice(b"/lib and self ");
        content.extend_from_slice(SELF.as_bytes());
        content.extend_from_slice(b" suffix padding past the hash-length bound");
        let content = Bytes::from(content);

        let (normalized, rewrites) = table.normalize(&content);
        assert_eq!(rewrites.len(), 2);
        assert!(!contains(&normalized, GLIBC_A.as_bytes()));
        assert!(!contains(&normalized, SELF.as_bytes()));

        let mut restored = normalized.to_vec();
        table.restore(&mut restored, &rewrites).unwrap();
        assert_eq!(restored, content);
    }

    #[test]
    fn restored_pieces_match_restore_at_every_split() {
        let table = RefTable::new(&[store_path(GLIBC_A, "glibc"), store_path(SELF, "hello")]);
        let original = Bytes::from(format!("ab{GLIBC_A}{SELF}cd{GLIBC_A}"));
        let (normalized, rewrites) = table.normalize(&original);
        assert_eq!(rewrites.len(), 3);

        for split in 0..=normalized.len() {
            let mut restored = Vec::new();
            for (offset, piece) in [(0, &normalized[..split]), (split, &normalized[split..])] {
                table
                    .restored_pieces(piece, offset as u64, &rewrites, |bytes| {
                        restored.extend_from_slice(bytes)
                    })
                    .unwrap();
            }
            assert_eq!(restored, original, "split at {split}");
        }
    }

    #[test]
    fn normalization_is_hash_independent() {
        // Two builds differing only in a dependency's hash normalize to
        // identical bytes: the dedup win.
        let build_a = RefTable::new(&[store_path(GLIBC_A, "glibc")]);
        let build_b = RefTable::new(&[store_path(GLIBC_B, "glibc")]);

        let mut a = b"header ".to_vec();
        a.extend_from_slice(GLIBC_A.as_bytes());
        a.extend_from_slice(b" trailer bytes beyond the hash window");
        let mut b = b"header ".to_vec();
        b.extend_from_slice(GLIBC_B.as_bytes());
        b.extend_from_slice(b" trailer bytes beyond the hash window");

        let (na, ra) = build_a.normalize(&Bytes::from(a));
        let (nb, rb) = build_b.normalize(&Bytes::from(b));
        assert_eq!(na, nb);
        assert_eq!(ra, rb);
    }

    #[test]
    fn empty_table_is_a_noop() {
        let table = RefTable::new(&[]);
        let data = Bytes::from_static(b"no references here, just content bytes to scan");
        let (normalized, rewrites) = table.normalize(&data);
        assert_eq!(normalized, data);
        assert!(rewrites.is_empty());
    }

    #[test]
    fn segments_normalize_like_the_whole_file() {
        // SHIFTED begins with the end of GLIBC_A, so which of the two is
        // found depends on where the previous match ended.
        const SHIFTED: &str = "7dfmy9cjm9c0d71ygfwbmy1xjlbj1v02";
        let table = RefTable::new(&[store_path(GLIBC_A, "glibc"), store_path(SHIFTED, "shifted")]);
        let content = format!(
            "abc{GLIBC_A}{GLIBC_A}xy{SHIFTED}{}z{GLIBC_A}",
            &GLIBC_A[21..]
        );
        let content = content.as_bytes();
        let (expected, expected_rewrites) = table.normalize(content);
        assert!(expected_rewrites.len() >= 4);

        for segment in 1..=content.len() {
            let mut normalized = Vec::new();
            let mut rewrites = Vec::new();
            let mut ahead: Vec<u8> = Vec::new();
            for offset in (0..content.len()).step_by(segment) {
                let len = segment.min(content.len() - offset);
                let end = (offset + len + HASH_LEN - 1).min(content.len());
                let mut data = std::mem::take(&mut ahead);
                data.extend_from_slice(&content[offset + data.len()..end]);
                table.normalize_segment(&mut data, offset as u64, len, &mut rewrites);
                ahead = data.split_off(len);
                normalized.extend(data);
            }
            assert_eq!(normalized, expected, "segments of {segment}");
            assert_eq!(rewrites, expected_rewrites, "segments of {segment}");
        }
    }

    #[test]
    fn restore_rejects_out_of_range() {
        let table = RefTable::new(&[store_path(GLIBC_A, "x")]);
        let mut data = vec![0u8; 10];
        assert!(matches!(
            table.restore(
                &mut data,
                &[Rewrite {
                    offset: 0,
                    ref_index: 0
                }]
            ),
            Err(Error::OffsetOutOfRange { .. })
        ));
        let mut data = vec![0u8; 64];
        assert!(matches!(
            table.restore(
                &mut data,
                &[Rewrite {
                    offset: 0,
                    ref_index: 5
                }]
            ),
            Err(Error::IndexOutOfRange { .. })
        ));
    }
}
