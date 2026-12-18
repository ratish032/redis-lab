//! RDB: Redis's binary snapshot format. A main server sends one to a new
//! replica so it can start with a full copy of the data.
//!
//! We write only what we need: string keys, with optional expiry times. We
//! read a little more, so a replica of a real Redis server can load what
//! Redis sends (extra header fields, numbers stored as integers, and
//! compressed strings).
//!
//! File layout:
//!   "REDIS0009"                         magic word and format version
//!   0xFA name value                     extra header field (skipped when read)
//!   0xFE db-number                      start of database 0
//!   0xFB size expires-size              size hint (skipped when read)
//!   [0xFC 8-byte expiry] 0x00 key value one string key; expiry in Unix ms
//!   0xFF 8-byte checksum                end of file
//!
//! We write a checksum of zero, which tells Redis "no checksum", and we do
//! not check checksums when reading.

/// One key from a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RdbEntry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    /// Unix time in milliseconds when the key expires, if it does.
    pub expires_at: Option<u64>,
}

const OP_AUX: u8 = 0xFA;
const OP_RESIZEDB: u8 = 0xFB;
const OP_EXPIRE_MS: u8 = 0xFC;
const OP_EXPIRE_SECS: u8 = 0xFD;
const OP_SELECTDB: u8 = 0xFE;
const OP_EOF: u8 = 0xFF;
const TYPE_STRING: u8 = 0;

/// Build a snapshot file from `entries`.
pub fn write(entries: &[RdbEntry]) -> Vec<u8> {
    let mut out = b"REDIS0009".to_vec();
    out.push(OP_SELECTDB);
    write_length(&mut out, 0);
    for e in entries {
        if let Some(t) = e.expires_at {
            out.push(OP_EXPIRE_MS);
            out.extend_from_slice(&t.to_le_bytes()); // little-endian: low byte first
        }
        out.push(TYPE_STRING);
        write_string(&mut out, &e.key);
        write_string(&mut out, &e.value);
    }
    out.push(OP_EOF);
    out.extend_from_slice(&[0; 8]); // checksum 0 = "not computed"
    out
}

/// A length takes 1, 2 or 5 bytes; the top two bits of the first byte say which.
fn write_length(out: &mut Vec<u8>, len: usize) {
    if len < 1 << 6 {
        out.push(len as u8); // 00xxxxxx
    } else if len < 1 << 14 {
        out.push(0x40 | (len >> 8) as u8); // 01xxxxxx xxxxxxxx
        out.push(len as u8);
    } else {
        out.push(0x80); // 10000000, then 4 bytes, high byte first
        out.extend_from_slice(&(len as u32).to_be_bytes());
    }
}

fn write_string(out: &mut Vec<u8>, s: &[u8]) {
    write_length(out, s.len());
    out.extend_from_slice(s);
}

/// Read a snapshot file.
pub fn read(data: &[u8]) -> Result<Vec<RdbEntry>, String> {
    let mut r = Reader { data, pos: 0 };
    let magic = r.take(9)?;
    if &magic[..5] != b"REDIS" {
        return Err("not an RDB file".into());
    }
    let mut entries = Vec::new();
    let mut expires_at = None;
    loop {
        match r.byte()? {
            OP_EOF => return Ok(entries),
            OP_AUX => {
                r.string()?;
                r.string()?;
            }
            OP_SELECTDB => {
                let db = r.length()?;
                if db != 0 {
                    return Err(format!("only database 0 is supported, found {db}"));
                }
            }
            OP_RESIZEDB => {
                r.length()?;
                r.length()?;
            }
            OP_EXPIRE_MS => {
                expires_at = Some(u64::from_le_bytes(r.take(8)?.try_into().unwrap()));
            }
            OP_EXPIRE_SECS => {
                let secs = u32::from_le_bytes(r.take(4)?.try_into().unwrap());
                expires_at = Some(secs as u64 * 1000);
            }
            TYPE_STRING => {
                let key = r.string()?;
                let value = r.string()?;
                entries.push(RdbEntry { key, value, expires_at: expires_at.take() });
            }
            other => return Err(format!("unsupported RDB entry type {other} (only strings are supported)")),
        }
    }
}

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

/// How a length field should be read.
enum Length {
    Plain(usize),
    /// The string is stored in a special form (an integer, or compressed).
    Special(u8),
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], String> {
        let end = self.pos.checked_add(n).filter(|&e| e <= self.data.len());
        let end = end.ok_or("RDB file ends too early")?;
        let bytes = &self.data[self.pos..end];
        self.pos = end;
        Ok(bytes)
    }

    fn byte(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn length_or_special(&mut self) -> Result<Length, String> {
        let first = self.byte()?;
        Ok(match first >> 6 {
            0 => Length::Plain((first & 0x3F) as usize),
            1 => Length::Plain((((first & 0x3F) as usize) << 8) | self.byte()? as usize),
            2 if first == 0x80 => Length::Plain(u32::from_be_bytes(self.take(4)?.try_into().unwrap()) as usize),
            2 if first == 0x81 => Length::Plain(u64::from_be_bytes(self.take(8)?.try_into().unwrap()) as usize),
            3 => Length::Special(first & 0x3F),
            _ => return Err(format!("bad length byte {first:#x}")),
        })
    }

    fn length(&mut self) -> Result<usize, String> {
        match self.length_or_special()? {
            Length::Plain(n) => Ok(n),
            Length::Special(_) => Err("expected a length".into()),
        }
    }

    fn string(&mut self) -> Result<Vec<u8>, String> {
        match self.length_or_special()? {
            Length::Plain(n) => Ok(self.take(n)?.to_vec()),
            // Numbers stored as 1, 2 or 4 little-endian bytes; we keep them as text.
            Length::Special(0) => Ok((self.byte()? as i8).to_string().into_bytes()),
            Length::Special(1) => Ok(i16::from_le_bytes(self.take(2)?.try_into().unwrap()).to_string().into_bytes()),
            Length::Special(2) => Ok(i32::from_le_bytes(self.take(4)?.try_into().unwrap()).to_string().into_bytes()),
            Length::Special(3) => {
                let compressed_len = self.length()?;
                let full_len = self.length()?;
                let compressed = self.take(compressed_len)?;
                lzf_decompress(compressed, full_len)
            }
            Length::Special(n) => Err(format!("unknown string encoding {n}")),
        }
    }
}

/// Undo LZF compression, which Redis uses for longer strings.
///
/// The input is a series of instructions. A control byte below 32 means
/// "copy the next (byte + 1) bytes as they are". Anything else means "repeat
/// some bytes we already produced": its top 3 bits give the length (7 means
/// "read one more byte and add it"), and its low 5 bits plus the next byte say
/// how far back to start.
fn lzf_decompress(input: &[u8], full_len: usize) -> Result<Vec<u8>, String> {
    let bad = || "bad LZF data".to_string();
    let mut out = Vec::with_capacity(full_len);
    let mut i = 0;
    while i < input.len() {
        let ctrl = input[i] as usize;
        i += 1;
        if ctrl < 32 {
            let run = input.get(i..i + ctrl + 1).ok_or_else(bad)?;
            out.extend_from_slice(run);
            i += ctrl + 1;
        } else {
            let mut len = ctrl >> 5;
            if len == 7 {
                len += *input.get(i).ok_or_else(bad)? as usize;
                i += 1;
            }
            let back = ((ctrl & 0x1F) << 8) + *input.get(i).ok_or_else(bad)? as usize + 1;
            i += 1;
            let start = out.len().checked_sub(back).ok_or_else(bad)?;
            // Byte by byte, because the copy may overlap what it is writing.
            for k in 0..len + 2 {
                out.push(out[start + k]);
            }
        }
    }
    if out.len() != full_len {
        return Err(bad());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(key: &str, value: &[u8], expires_at: Option<u64>) -> RdbEntry {
        RdbEntry { key: key.into(), value: value.to_vec(), expires_at }
    }

    #[test]
    fn write_then_read() {
        let entries = vec![
            entry("a", b"1", None),
            entry("b", b"hello", Some(1_800_000_000_000)),
            entry("long", &vec![b'x'; 70], None),       // 2-byte length
            entry("huge", &vec![b'y'; 20_000], Some(5)), // 5-byte length
            entry("", b"", None),
        ];
        assert_eq!(read(&write(&entries)).unwrap(), entries);
    }

    #[test]
    fn empty_snapshot() {
        assert_eq!(read(&write(&[])).unwrap(), vec![]);
    }

    #[test]
    fn reads_redis_extras() {
        // Header fields, a size hint, an expiry in seconds and integer strings,
        // as real Redis writes them.
        let mut f = b"REDIS0011".to_vec();
        f.extend([OP_AUX, 9]);
        f.extend(b"redis-ver");
        f.extend([5]);
        f.extend(b"7.0.0");
        f.extend([OP_AUX, 10]);
        f.extend(b"redis-bits");
        f.extend([0xC0, 64]); // the number 64, as one byte
        f.extend([OP_SELECTDB, 0, OP_RESIZEDB, 2, 1]);
        f.extend([OP_EXPIRE_SECS]);
        f.extend(2_000_000_000u32.to_le_bytes());
        f.extend([TYPE_STRING, 1, b'n', 0xC1]);
        f.extend((-300i16).to_le_bytes());
        f.extend([TYPE_STRING, 1, b'm', 0xC2]);
        f.extend(100_000i32.to_le_bytes());
        f.extend([OP_EOF]);
        f.extend([7; 8]); // some checksum; not checked
        assert_eq!(
            read(&f).unwrap(),
            vec![entry("n", b"-300", Some(2_000_000_000_000)), entry("m", b"100000", None)]
        );
    }

    #[test]
    fn lzf() {
        // "abc" as is, then "repeat 6 bytes starting 3 back".
        let packed = [2, b'a', b'b', b'c', (4 << 5), 2];
        assert_eq!(lzf_decompress(&packed, 9).unwrap(), b"abcabcabc");
        // Long repeat: length field 7 plus an extra byte.
        let packed = [0, b'z', (7 << 5), 3, 0];
        assert_eq!(lzf_decompress(&packed, 13).unwrap(), vec![b'z'; 13]);
        assert!(lzf_decompress(&[0x20, 5], 3).is_err(), "points before the start");
        assert!(lzf_decompress(&[5, b'a'], 6).is_err(), "run past the end");
    }

    #[test]
    fn compressed_string_in_file() {
        let mut f = b"REDIS0009".to_vec();
        f.extend([TYPE_STRING, 1, b'k', 0xC3, 6, 9, 2, b'a', b'b', b'c', (4 << 5), 2, OP_EOF]);
        f.extend([0; 8]);
        assert_eq!(read(&f).unwrap(), vec![entry("k", b"abcabcabc", None)]);
    }

    #[test]
    fn rejects_bad_files() {
        assert!(read(b"NOTREDIS0").is_err());
        assert!(read(b"REDIS0009").is_err(), "no end marker");
        assert!(read(b"REDIS0009\x04").is_err(), "a list: not supported");
    }
}
