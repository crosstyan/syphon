use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use sha1::{Digest, Sha1};

const MAX_BENCODE_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentFile {
    pub rel_path: PathBuf,
    pub offset: u64,
    pub length: u64,
    pub is_padding: bool,
}

pub type FileEntry = TorrentFile;

fn validate_path_component(s: &str, context_label: &str) -> Result<()> {
    if s.is_empty()
        || s == "."
        || s == ".."
        || s.contains('/')
        || s.contains('\\')
        || s.contains('\0')
    {
        bail!("unsafe path component {s:?} in {context_label}");
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceFileSlice {
    pub file_idx: usize,
    pub file_offset: u64,
    pub piece_offset: usize,
    pub len: usize,
}

#[derive(Debug, Clone)]
pub struct TorrentMeta {
    pub name: String,
    pub is_multi_file: bool,
    pub is_private: bool,
    pub infohash_bytes: [u8; 20],
    pub infohash_hex: String,
    pub piece_length: u64,
    pub total_size: u64,
    pub piece_hashes: Vec<[u8; 20]>,
    pub files: Vec<TorrentFile>,
}

impl TorrentMeta {
    pub fn from_file(path: &Path) -> Result<Self> {
        let bytes = std::fs::read(path)
            .with_context(|| format!("failed to read torrent file {}", path.display()))?;
        Self::from_bytes(&bytes)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (root, _) = parse_value(bytes, 0, 0).context("invalid torrent bencode")?;
        let root_dict = root
            .as_dict()
            .ok_or_else(|| anyhow!("torrent root is not a bencode dictionary"))?;
        let info_val = root_dict
            .get(b"info".as_slice())
            .ok_or_else(|| anyhow!("torrent missing 'info' dictionary"))?;

        let raw_info = &bytes[info_val.span.0..info_val.span.1];
        let infohash_bytes: [u8; 20] = Sha1::digest(raw_info).into();
        let infohash_hex = hex::encode(infohash_bytes);

        let info = info_val
            .as_dict()
            .ok_or_else(|| anyhow!("'info' field is not a dictionary"))?;

        let name = String::from_utf8(
            info.get(b"name".as_slice())
                .and_then(BVal::as_bytes)
                .ok_or_else(|| anyhow!("torrent info missing 'name'"))?
                .to_vec(),
        )
        .context("torrent info 'name' is not valid UTF-8")?;
        validate_path_component(&name, "torrent info 'name'")?;

        let piece_length_i64 = info
            .get(b"piece length".as_slice())
            .and_then(BVal::as_int)
            .ok_or_else(|| anyhow!("torrent info missing 'piece length'"))?;
        if piece_length_i64 <= 0 {
            bail!("invalid piece length: {piece_length_i64}");
        }
        let piece_length = u64::try_from(piece_length_i64)?;

        let pieces_raw = info
            .get(b"pieces".as_slice())
            .and_then(BVal::as_bytes)
            .ok_or_else(|| anyhow!("torrent info missing 'pieces'"))?;
        if pieces_raw.len() % 20 != 0 {
            bail!(
                "torrent 'pieces' byte length {} is not a multiple of 20",
                pieces_raw.len()
            );
        }
        let piece_hashes: Vec<[u8; 20]> = pieces_raw
            .chunks_exact(20)
            .map(|c| {
                let mut h = [0u8; 20];
                h.copy_from_slice(c);
                h
            })
            .collect();

        let mut files = Vec::new();
        let mut total_size = 0u64;
        let is_multi_file = if let Some(file_list) =
            info.get(b"files".as_slice()).and_then(BVal::as_list)
        {
            for (idx, item) in file_list.iter().enumerate() {
                let fd = item
                    .as_dict()
                    .ok_or_else(|| anyhow!("file entry {idx} is not a dictionary"))?;
                let len_i64 = fd
                    .get(b"length".as_slice())
                    .and_then(BVal::as_int)
                    .ok_or_else(|| anyhow!("file entry {idx} missing 'length'"))?;
                if len_i64 < 0 {
                    bail!("file entry {idx} has negative length {len_i64}");
                }
                let length = u64::try_from(len_i64)?;
                let path_parts = fd
                    .get(b"path".as_slice())
                    .and_then(BVal::as_list)
                    .ok_or_else(|| anyhow!("file entry {idx} missing 'path'"))?;
                if path_parts.is_empty() {
                    bail!("file entry {idx} has empty 'path' list");
                }
                let mut rel_path = PathBuf::new();
                let mut first_part_is_dot_pad = false;
                for (part_idx, part) in path_parts.iter().enumerate() {
                    let s = std::str::from_utf8(
                        part.as_bytes()
                            .ok_or_else(|| anyhow!("file entry {idx} path component not bytes"))?,
                    )
                    .with_context(|| format!("file entry {idx} has non-UTF8 path component"))?;
                    validate_path_component(s, &format!("torrent file entry {idx}"))?;
                    if part_idx == 0 && s == ".pad" {
                        first_part_is_dot_pad = true;
                    }
                    rel_path.push(s);
                }
                let attr_is_padding = fd
                    .get(b"attr".as_slice())
                    .and_then(BVal::as_bytes)
                    .is_some_and(|a| a.contains(&b'p'));
                let is_padding = attr_is_padding || first_part_is_dot_pad;
                files.push(TorrentFile {
                    rel_path,
                    offset: total_size,
                    length,
                    is_padding,
                });
                total_size = total_size
                    .checked_add(length)
                    .ok_or_else(|| anyhow!("torrent total size overflow"))?;
            }
            true
        } else {
            let len_i64 = info
                .get(b"length".as_slice())
                .and_then(BVal::as_int)
                .ok_or_else(|| anyhow!("single-file torrent missing 'length'"))?;
            if len_i64 < 0 {
                bail!("negative torrent length {len_i64}");
            }
            let length = u64::try_from(len_i64)?;
            let is_padding = info
                .get(b"attr".as_slice())
                .and_then(BVal::as_bytes)
                .is_some_and(|a| a.contains(&b'p'));
            files.push(TorrentFile {
                rel_path: PathBuf::from(&name),
                offset: 0,
                length,
                is_padding,
            });
            total_size = length;
            false
        };

        let expected_pieces = if total_size == 0 {
            0
        } else {
            total_size.div_ceil(piece_length)
        };
        if piece_hashes.len() as u64 != expected_pieces {
            bail!(
                "piece hash count {} does not match expected {} for total_size={} piece_length={}",
                piece_hashes.len(),
                expected_pieces,
                total_size,
                piece_length
            );
        }

        let is_private = info.get(b"private".as_slice()).and_then(BVal::as_int) == Some(1);

        Ok(Self {
            name,
            is_multi_file,
            is_private,
            infohash_bytes,
            infohash_hex,
            piece_length,
            total_size,
            piece_hashes,
            files,
        })
    }

    pub fn num_pieces(&self) -> u32 {
        u32::try_from(self.piece_hashes.len()).expect("piece count fits in u32")
    }

    pub fn piece_actual_length(&self, piece: u32) -> Option<u64> {
        if piece as usize >= self.piece_hashes.len() {
            return None;
        }
        let start = u64::from(piece) * self.piece_length;
        let rem = self.total_size.saturating_sub(start);
        Some(rem.min(self.piece_length))
    }

    pub fn piece_hash(&self, piece: u32) -> Option<[u8; 20]> {
        self.piece_hashes.get(piece as usize).copied()
    }

    /// Map a piece index to the destination file path relative to `dest_root`.
    pub fn file_disk_path(&self, dest_root: &Path, file_idx: usize) -> PathBuf {
        let f = &self.files[file_idx];
        if self.is_multi_file {
            dest_root.join(&self.name).join(&f.rel_path)
        } else {
            dest_root.join(&f.rel_path)
        }
    }

    /// Return the 1..K non-padding file slices covered by `piece`.
    pub fn piece_file_slices(&self, piece: u32) -> Vec<PieceFileSlice> {
        let Some(plen) = self.piece_actual_length(piece) else {
            return Vec::new();
        };
        let p_start = u64::from(piece) * self.piece_length;
        let p_end = p_start + plen;

        let mut slices = Vec::new();
        // Binary search to first file whose end > p_start.
        let first = self
            .files
            .partition_point(|f| f.offset + f.length <= p_start);
        for (file_idx, f) in self.files.iter().enumerate().skip(first) {
            if f.offset >= p_end {
                break;
            }
            if f.length == 0 || f.is_padding {
                continue;
            }
            let a = p_start.max(f.offset);
            let b = p_end.min(f.offset + f.length);
            if a < b {
                slices.push(PieceFileSlice {
                    file_idx,
                    file_offset: a - f.offset,
                    piece_offset: usize::try_from(a - p_start).expect("piece_offset fits usize"),
                    len: usize::try_from(b - a).expect("slice len fits usize"),
                });
            }
        }
        slices
    }
}

/// Read qBittorrent / libtorrent `.fastresume` MSB-first piece bitfield.
pub fn load_fastresume_bitfield(path: &Path, num_pieces: usize) -> Result<Vec<bool>> {
    let bytes = std::fs::read(path)
        .with_context(|| format!("failed to read fastresume file {}", path.display()))?;
    parse_fastresume_bitfield(&bytes, num_pieces)
}

pub fn parse_fastresume_bitfield(bytes: &[u8], num_pieces: usize) -> Result<Vec<bool>> {
    let (root, _) = parse_value(bytes, 0, 0).context("invalid fastresume bencode")?;
    let dict = root
        .as_dict()
        .ok_or_else(|| anyhow!("fastresume root is not a dictionary"))?;
    let pc = dict
        .get(b"pieces".as_slice())
        .and_then(BVal::as_bytes)
        .ok_or_else(|| anyhow!("fastresume missing 'pieces' field"))?;

    if num_pieces == 1 && pc.len() == 1 {
        // Disambiguate libtorrent 2.x MSB-packed (0x80) vs legacy libtorrent 1.x byte-per-piece (0x01).
        return Ok(vec![(pc[0] & 0x80) != 0 || pc[0] == 1]);
    }

    let expected_bytes = num_pieces.div_ceil(8);
    if pc.len() == expected_bytes {
        let mut have = Vec::with_capacity(num_pieces);
        for i in 0..num_pieces {
            let bit = (pc[i >> 3] & (0x80u8 >> (i & 7))) != 0;
            have.push(bit);
        }
        return Ok(have);
    }

    // Legacy libtorrent 1.x byte-per-piece layout fallback (1 byte per piece: 0 or 1).
    if pc.len() == num_pieces {
        return Ok(pc.iter().map(|&b| b != 0).collect());
    }

    bail!(
        "unexpected fastresume 'pieces' length {} for {} pieces (expected {} packed bytes)",
        pc.len(),
        num_pieces,
        expected_bytes
    )
}

// ---------------------------------------------------------------------------
// Minimal zero-copy bencode parser preserving exact raw spans
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct BVal<'a> {
    span: (usize, usize),
    kind: BKind<'a>,
}

#[derive(Debug)]
enum BKind<'a> {
    Int(i64),
    Bytes(&'a [u8]),
    List(Vec<BVal<'a>>),
    Dict(BTreeMap<&'a [u8], BVal<'a>>),
}

impl<'a> BVal<'a> {
    fn as_int(&self) -> Option<i64> {
        match self.kind {
            BKind::Int(v) => Some(v),
            _ => None,
        }
    }

    fn as_bytes(&self) -> Option<&'a [u8]> {
        match self.kind {
            BKind::Bytes(b) => Some(b),
            _ => None,
        }
    }

    fn as_list(&self) -> Option<&[BVal<'a>]> {
        match &self.kind {
            BKind::List(l) => Some(l),
            _ => None,
        }
    }

    fn as_dict(&self) -> Option<&BTreeMap<&'a [u8], BVal<'a>>> {
        match &self.kind {
            BKind::Dict(d) => Some(d),
            _ => None,
        }
    }
}

fn parse_value(input: &[u8], pos: usize, depth: usize) -> Result<(BVal<'_>, usize)> {
    if depth > MAX_BENCODE_DEPTH {
        bail!("bencode nesting depth exceeds maximum ({MAX_BENCODE_DEPTH}) at byte {pos}");
    }
    let start = pos;
    let &b = input
        .get(pos)
        .ok_or_else(|| anyhow!("unexpected EOF in bencode at byte {pos}"))?;
    match b {
        b'i' => {
            let end = input[pos + 1..]
                .iter()
                .position(|&c| c == b'e')
                .map(|rel| pos + 1 + rel)
                .ok_or_else(|| anyhow!("unterminated bencode int at byte {pos}"))?;
            let s =
                std::str::from_utf8(&input[pos + 1..end]).context("non-UTF8 bencode integer")?;
            let n: i64 = s
                .parse()
                .with_context(|| format!("invalid bencode int {s:?}"))?;
            Ok((
                BVal {
                    span: (start, end + 1),
                    kind: BKind::Int(n),
                },
                end + 1,
            ))
        }
        b'l' => {
            let mut p = pos + 1;
            let mut items = Vec::new();
            while *input
                .get(p)
                .ok_or_else(|| anyhow!("unterminated bencode list at {pos}"))?
                != b'e'
            {
                let (v, next) = parse_value(input, p, depth + 1)?;
                items.push(v);
                p = next;
            }
            Ok((
                BVal {
                    span: (start, p + 1),
                    kind: BKind::List(items),
                },
                p + 1,
            ))
        }
        b'd' => {
            let mut p = pos + 1;
            let mut map = BTreeMap::new();
            while *input
                .get(p)
                .ok_or_else(|| anyhow!("unterminated bencode dict at {pos}"))?
                != b'e'
            {
                let (k, next_k) = parse_value(input, p, depth + 1)?;
                let key_bytes = k
                    .as_bytes()
                    .ok_or_else(|| anyhow!("non-byte dict key at {p}"))?;
                let (v, next_v) = parse_value(input, next_k, depth + 1)?;
                map.insert(key_bytes, v);
                p = next_v;
            }
            Ok((
                BVal {
                    span: (start, p + 1),
                    kind: BKind::Dict(map),
                },
                p + 1,
            ))
        }
        b'0'..=b'9' => {
            let colon = input[pos..]
                .iter()
                .position(|&c| c == b':')
                .map(|rel| pos + rel)
                .ok_or_else(|| anyhow!("missing ':' in bencode bytes at {pos}"))?;
            let len_str = std::str::from_utf8(&input[pos..colon])?;
            let len: usize = len_str
                .parse()
                .with_context(|| format!("invalid byte length {len_str:?}"))?;
            let data_start = colon + 1;
            let data_end = data_start
                .checked_add(len)
                .ok_or_else(|| anyhow!("bencode byte length overflow"))?;
            if data_end > input.len() {
                bail!("bencode bytes past EOF at {pos}");
            }
            Ok((
                BVal {
                    span: (start, data_end),
                    kind: BKind::Bytes(&input[data_start..data_end]),
                },
                data_end,
            ))
        }
        other => bail!("unexpected bencode token 0x{other:02x} at byte {pos}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_multifile_and_slices_with_short_last_piece() {
        // 2 files: 10 bytes + 15 bytes = 25 bytes, piece_length = 8 => 4 pieces (8, 8, 8, 1)
        let data = b"0123456789abcdefghijklmno";
        let mut pieces = Vec::new();
        for chunk in data.chunks(8) {
            pieces.extend_from_slice(&Sha1::digest(chunk));
        }

        let mut torrent = Vec::new();
        torrent.extend_from_slice(b"d4:infod5:filesl");
        torrent.extend_from_slice(b"d6:lengthi10e4:pathl5:a.binee");
        torrent.extend_from_slice(b"d6:lengthi15e4:pathl3:sub5:b.binee");
        torrent.extend_from_slice(b"e4:name4:root12:piece lengthi8e6:pieces");
        torrent.extend_from_slice(format!("{}:", pieces.len()).as_bytes());
        torrent.extend_from_slice(&pieces);
        torrent.extend_from_slice(b"ee");

        let meta = TorrentMeta::from_bytes(&torrent).unwrap();
        assert_eq!(meta.name, "root");
        assert!(meta.is_multi_file);
        assert_eq!(meta.num_pieces(), 4);
        assert_eq!(meta.total_size, 25);
        assert_eq!(meta.piece_actual_length(0), Some(8));
        assert_eq!(meta.piece_actual_length(3), Some(1));
        assert_eq!(meta.piece_actual_length(4), None);

        // Piece 1 covers bytes [8..16): 2 bytes of file 0 (@8..10) + 6 bytes of file 1 (@0..6)
        let slices = meta.piece_file_slices(1);
        assert_eq!(
            slices,
            vec![
                PieceFileSlice {
                    file_idx: 0,
                    file_offset: 8,
                    piece_offset: 0,
                    len: 2,
                },
                PieceFileSlice {
                    file_idx: 1,
                    file_offset: 0,
                    piece_offset: 2,
                    len: 6,
                }
            ]
        );
    }

    #[test]
    fn parses_fastresume_msb_bitfield_and_single_piece_legacy() {
        // 10 pieces -> 2 bytes: 0b1010_0001 (pieces 0,2,7) and 0b1100_0000 (pieces 8,9)
        let mut fr = Vec::new();
        fr.extend_from_slice(b"d6:pieces2:");
        fr.push(0b1010_0001);
        fr.push(0b1100_0000);
        fr.push(b'e');

        let have = parse_fastresume_bitfield(&fr, 10).unwrap();
        assert_eq!(
            have,
            vec![
                true, false, true, false, false, false, false, true, true, true
            ]
        );

        // 1-piece fastresume: packed MSB (0x80), legacy byte-per-piece (0x01), and missing (0x00)
        assert_eq!(
            parse_fastresume_bitfield(b"d6:pieces1:\x80e", 1).unwrap(),
            vec![true]
        );
        assert_eq!(
            parse_fastresume_bitfield(b"d6:pieces1:\x01e", 1).unwrap(),
            vec![true]
        );
        assert_eq!(
            parse_fastresume_bitfield(b"d6:pieces1:\x00e", 1).unwrap(),
            vec![false]
        );
    }

    #[test]
    fn rejects_path_traversal_empty_paths_and_deep_bencode() {
        let dummy_hash = [0u8; 20];

        // Unsafe single-file info.name variants
        for bad_name in ["", ".", "..", "../evil", "a/b", "a\\b", "/etc/passwd"] {
            let mut t = Vec::new();
            t.extend_from_slice(b"d4:infod6:lengthi4e4:name");
            t.extend_from_slice(format!("{}:{bad_name}", bad_name.len()).as_bytes());
            t.extend_from_slice(b"12:piece lengthi8e6:pieces20:");
            t.extend_from_slice(&dummy_hash);
            t.extend_from_slice(b"ee");
            assert!(
                TorrentMeta::from_bytes(&t).is_err(),
                "expected error for bad name {bad_name:?}"
            );
        }

        // Empty multi-file path list
        let mut empty_path = Vec::new();
        empty_path.extend_from_slice(
            b"d4:infod5:filesld6:lengthi4e4:pathleee4:name4:root12:piece lengthi8e6:pieces20:",
        );
        empty_path.extend_from_slice(&dummy_hash);
        empty_path.extend_from_slice(b"ee");
        assert!(TorrentMeta::from_bytes(&empty_path).is_err());

        // Deeply nested bencode list > MAX_BENCODE_DEPTH
        let mut nested = vec![b'l'; MAX_BENCODE_DEPTH + 5];
        nested.extend(std::iter::repeat_n(b'e', MAX_BENCODE_DEPTH + 5));
        assert!(TorrentMeta::from_bytes(&nested).is_err());
    }

    #[test]
    fn skips_bep47_padding_files_in_piece_slices_while_preserving_offsets() {
        // File 0: "a.bin" (5 bytes)
        // File 1: ".pad/3" with attr="p" (3 bytes padding to align to 8-byte piece boundary)
        // File 2: ".pad/2" without attr (2 bytes .pad/ convention inside piece 1)
        // File 3: "b.bin" (6 bytes, offset 10..16 -> piece_offset 2..8 in piece 1)
        let data = b"12345\0\0\0\0\0abcdef";
        let mut pieces = Vec::new();
        for chunk in data.chunks(8) {
            pieces.extend_from_slice(&Sha1::digest(chunk));
        }

        let mut torrent = Vec::new();
        torrent.extend_from_slice(b"d4:infod5:filesl");
        torrent.extend_from_slice(b"d6:lengthi5e4:pathl5:a.binee");
        torrent.extend_from_slice(b"d4:attr1:p6:lengthi3e4:pathl4:.pad1:3ee");
        torrent.extend_from_slice(b"d6:lengthi2e4:pathl4:.pad1:2ee");
        torrent.extend_from_slice(b"d6:lengthi6e4:pathl5:b.binee");
        torrent.extend_from_slice(b"e4:name4:root12:piece lengthi8e6:pieces");
        torrent.extend_from_slice(format!("{}:", pieces.len()).as_bytes());
        torrent.extend_from_slice(&pieces);
        torrent.extend_from_slice(b"ee");

        let meta = TorrentMeta::from_bytes(&torrent).unwrap();
        assert_eq!(meta.total_size, 16);
        assert!(!meta.files[0].is_padding);
        assert!(meta.files[1].is_padding);
        assert!(meta.files[2].is_padding);
        assert!(!meta.files[3].is_padding);
        assert_eq!(meta.files[3].offset, 10);

        // Piece 0 should only yield slice for file 0 (0..5), skipping file 1 (.pad/3)
        assert_eq!(
            meta.piece_file_slices(0),
            vec![PieceFileSlice {
                file_idx: 0,
                file_offset: 0,
                piece_offset: 0,
                len: 5,
            }]
        );
        // Piece 1 should skip file 2 (.pad/2 at piece_offset 0..2) and yield file 3 at piece_offset 2..8
        assert_eq!(
            meta.piece_file_slices(1),
            vec![PieceFileSlice {
                file_idx: 3,
                file_offset: 0,
                piece_offset: 2,
                len: 6,
            }]
        );
    }

    #[test]
    fn parses_external_torrent_from_env_if_set() {
        let Some(raw_path) = std::env::var_os("SYPHON_TEST_TORRENT_PATH") else {
            return;
        };
        let path = Path::new(&raw_path);
        if !path.exists() {
            return;
        }
        let meta = TorrentMeta::from_file(path).unwrap();
        assert_eq!(meta.infohash_hex.len(), 40);
        assert!(meta.num_pieces() > 0);
        assert!(meta.piece_length > 0);
        assert!(meta.total_size > 0);
        assert!(!meta.files.is_empty());
        let last_len = meta.piece_actual_length(meta.num_pieces() - 1).unwrap();
        assert!(last_len > 0 && last_len <= meta.piece_length);
    }
}
