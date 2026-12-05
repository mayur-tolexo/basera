//! Encrypted snapshots (RFC-0008): a snapshot tar sealed with AES-256-GCM in 64 KiB segments
//! under a fresh data key, which the daemon's key wraps.
//!
//! ```text
//! "BSN1"            4 bytes: magic and version
//! key id            8 bytes: the first 8 of SHA-256 of the wrapping key, which is HKDF-SHA256 of
//!                   the key file with info "basera snapshot wrap v1", so snapshots never share a
//!                   key with the env values the file's key seals
//! wrapped data key  12-byte nonce, then the random 32-byte data key sealed under the wrapping
//!                   key (32 bytes and a 16-byte tag); AAD = the binding
//! nonce prefix      7 random bytes
//! segments          64 KiB of tar each (the last shorter, possibly empty), sealed under the data
//!                   key with nonce = prefix | u32 big-endian counter | 1 if last else 0, AAD =
//!                   the binding, followed by their 16-byte tag
//! ```
//!
//! The binding is `<tenant>/<uid>` of the agent the snapshot belongs to, as for sealed env
//! values. The counter stops reordering, the last flag stops truncation, and the binding stops a
//! snapshot being restored as another agent.

use base64::Engine;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use sha2::{Digest, Sha256};
use std::io::{self, Read, Write};
use std::sync::Arc;

/// The first bytes of an encrypted snapshot.
pub const MAGIC: &[u8; 4] = b"BSN1";
/// Plaintext bytes per segment.
pub const SEGMENT: usize = 64 * 1024;
const TAG: usize = 16;
const KEY_LEN: usize = 32;
const PREFIX: usize = 7;
const WRAPPED: usize = NONCE_LEN + KEY_LEN + TAG;
/// A sealed segment of a full `SEGMENT` of plaintext.
const FULL: usize = SEGMENT + TAG;

/// A 32-byte key that wraps snapshots' data keys.
#[derive(Clone)]
pub struct Key {
    id: [u8; 8],
    key: Arc<LessSafeKey>,
}

impl std::fmt::Debug for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Key({})", hex(&self.id))
    }
}

impl Key {
    /// A key file's contents: 32 raw bytes, or their base64 (surrounding whitespace allowed).
    pub fn from_file_contents(raw: &[u8]) -> Result<Self, String> {
        let bytes = if raw.len() == KEY_LEN {
            raw.to_vec()
        } else {
            base64::engine::general_purpose::STANDARD
                .decode(raw.trim_ascii())
                .map_err(|_| {
                    format!(
                        "a key is 32 bytes, raw or in base64 (`openssl rand -base64 32`); this one \
                         is {} bytes and not base64",
                        raw.len()
                    )
                })?
        };
        if bytes.len() != KEY_LEN {
            return Err(format!("a key is 32 bytes; this one is {}", bytes.len()));
        }
        let wrap = derive_wrapping_key(&bytes);
        let mut id = [0u8; 8];
        id.copy_from_slice(&Sha256::digest(wrap)[..8]);
        Ok(Self {
            id,
            key: Arc::new(aes_key(&wrap).map_err(|e| e.to_string())?),
        })
    }

    /// The first 8 bytes of SHA-256 of the key, which names it in a snapshot's header.
    pub fn id(&self) -> [u8; 8] {
        self.id
    }
}

/// The keys a daemon seals and opens snapshots with.
#[derive(Debug, Clone, Default)]
pub struct Keyring {
    /// Seals new snapshots and opens its own; `None` writes them in the clear.
    pub current: Option<Key>,
    /// Only open: snapshots sealed before a rotation.
    pub previous: Vec<Key>,
    /// Refuse to open a snapshot in the clear.
    pub require_encryption: bool,
}

impl Keyring {
    fn find(&self, id: &[u8]) -> Option<&Key> {
        self.current
            .iter()
            .chain(&self.previous)
            .find(|k| k.id[..] == *id)
    }

    fn is_empty(&self) -> bool {
        self.current.is_none() && self.previous.is_empty()
    }
}

/// The key that wraps data keys: derived from the file's key, so it is never the key the same
/// file seals env values with.
fn derive_wrapping_key(file_key: &[u8]) -> [u8; KEY_LEN] {
    struct Len;
    impl ring::hkdf::KeyType for Len {
        fn len(&self) -> usize {
            KEY_LEN
        }
    }
    let prk = ring::hkdf::Salt::new(ring::hkdf::HKDF_SHA256, &[]).extract(file_key);
    let mut out = [0u8; KEY_LEN];
    #[allow(clippy::expect_used)]
    prk.expand(&[b"basera snapshot wrap v1"], Len)
        .and_then(|okm| okm.fill(&mut out))
        .expect("32 bytes is a valid HKDF-SHA256 output length");
    out
}

fn aes_key(bytes: &[u8]) -> io::Result<LessSafeKey> {
    UnboundKey::new(&AES_256_GCM, bytes)
        .map(LessSafeKey::new)
        .map_err(|_| io::Error::other("not an AES-256 key"))
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn random<const N: usize>() -> io::Result<[u8; N]> {
    let mut b = [0u8; N];
    getrandom::fill(&mut b).map_err(|e| io::Error::other(e.to_string()))?;
    Ok(b)
}

fn segment_nonce(prefix: &[u8; PREFIX], counter: u32, last: bool) -> Nonce {
    let mut n = [0u8; NONCE_LEN];
    n[..PREFIX].copy_from_slice(prefix);
    n[PREFIX..PREFIX + 4].copy_from_slice(&counter.to_be_bytes());
    n[NONCE_LEN - 1] = u8::from(last);
    Nonce::assume_unique_for_key(n)
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// Seals what is written into `W`; [`SealWriter::finish`] writes the last segment, and a writer
/// dropped without it leaves a snapshot that opens as truncated.
pub struct SealWriter<W: Write> {
    inner: W,
    key: LessSafeKey,
    prefix: [u8; PREFIX],
    bound_to: Vec<u8>,
    counter: u32,
    buf: Vec<u8>,
}

impl<W: Write> std::fmt::Debug for SealWriter<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SealWriter")
            .field("counter", &self.counter)
            .finish_non_exhaustive()
    }
}

impl<W: Write> SealWriter<W> {
    /// Writes the header to `inner`: a fresh data key wrapped under `key` for `bound_to`.
    pub fn new(mut inner: W, key: &Key, bound_to: &str) -> io::Result<Self> {
        let data_key: [u8; KEY_LEN] = random()?;
        let wrap_nonce: [u8; NONCE_LEN] = random()?;
        let prefix: [u8; PREFIX] = random()?;
        let mut wrapped = data_key.to_vec();
        key.key
            .seal_in_place_append_tag(
                Nonce::assume_unique_for_key(wrap_nonce),
                Aad::from(bound_to.as_bytes()),
                &mut wrapped,
            )
            .map_err(|_| io::Error::other("could not wrap the data key"))?;
        inner.write_all(MAGIC)?;
        inner.write_all(&key.id)?;
        inner.write_all(&wrap_nonce)?;
        inner.write_all(&wrapped)?;
        inner.write_all(&prefix)?;
        Ok(Self {
            inner,
            key: aes_key(&data_key)?,
            prefix,
            bound_to: bound_to.as_bytes().to_vec(),
            counter: 0,
            buf: Vec::with_capacity(FULL),
        })
    }

    fn seal_segment(&mut self, last: bool) -> io::Result<()> {
        let nonce = segment_nonce(&self.prefix, self.counter, last);
        self.key
            .seal_in_place_append_tag(nonce, Aad::from(&self.bound_to), &mut self.buf)
            .map_err(|_| io::Error::other("could not seal a segment"))?;
        self.inner.write_all(&self.buf)?;
        self.buf.clear();
        self.counter = self
            .counter
            .checked_add(1)
            .ok_or_else(|| io::Error::other("snapshot over 256 TiB"))?;
        Ok(())
    }

    /// Seals the last segment, even an empty one, and returns the inner writer.
    pub fn finish(mut self) -> io::Result<W> {
        self.seal_segment(true)?;
        self.inner.flush()?;
        Ok(self.inner)
    }
}

impl<W: Write> Write for SealWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        // A full buffer is sealed only once more data comes: until then it may be the last.
        if self.buf.len() == SEGMENT {
            self.seal_segment(false)?;
        }
        let n = data.len().min(SEGMENT - self.buf.len());
        self.buf.extend_from_slice(&data[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// A snapshot's plaintext, checked segment by segment as it is read.
#[derive(Debug)]
pub struct Opened<R: Read>(Inner<R>);

#[derive(Debug)]
enum Inner<R: Read> {
    Plain(io::Chain<io::Cursor<Vec<u8>>, R>),
    Sealed(Box<Segments<R>>),
}

impl<R: Read> Opened<R> {
    /// Whether the snapshot was encrypted (and is being checked as it is read).
    pub fn is_sealed(&self) -> bool {
        matches!(self.0, Inner::Sealed(_))
    }
}

impl<R: Read> Read for Opened<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut self.0 {
            Inner::Plain(r) => r.read(buf),
            Inner::Sealed(r) => r.read(buf),
        }
    }
}

/// Reads `want` bytes or up to EOF onto the end of `buf`.
fn fill(r: &mut impl Read, buf: &mut Vec<u8>, want: usize) -> io::Result<()> {
    let start = buf.len();
    buf.resize(want, 0);
    let mut got = start;
    while got < want {
        match r.read(&mut buf[got..]) {
            Ok(0) => break,
            Ok(n) => got += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => {
                buf.truncate(got);
                return Err(e);
            }
        }
    }
    buf.truncate(got);
    Ok(())
}

/// Opens snapshot `r` for agent `bound_to`: an encrypted one under a key of `keys`, a plain one
/// as it is unless `keys` requires encryption. Fails before returning on a wrong key or agent.
pub fn open<R: Read>(mut r: R, keys: Option<&Keyring>, bound_to: &str) -> io::Result<Opened<R>> {
    let mut head = Vec::with_capacity(MAGIC.len());
    fill(&mut r, &mut head, MAGIC.len())?;
    if head != MAGIC {
        if keys.is_some_and(|k| k.require_encryption) {
            return Err(invalid(
                "snapshot is not encrypted and require_encryption is set",
            ));
        }
        return Ok(Opened(Inner::Plain(io::Cursor::new(head).chain(r))));
    }
    let Some(keys) = keys.filter(|k| !k.is_empty()) else {
        return Err(invalid(
            "snapshot is encrypted; set [snapshots] secret_key_file",
        ));
    };
    let mut rest = Vec::with_capacity(8 + WRAPPED + PREFIX);
    fill(&mut r, &mut rest, 8 + WRAPPED + PREFIX)?;
    if rest.len() < 8 + WRAPPED + PREFIX {
        return Err(invalid("snapshot truncated"));
    }
    let (id, rest) = rest.split_at(8);
    let (wrapped, prefix) = rest.split_at(WRAPPED);
    let key = keys.find(id).ok_or_else(|| {
        invalid(format!(
            "snapshot is encrypted with a key this daemon doesn't have (id {})",
            hex(id)
        ))
    })?;
    let (nonce, sealed) = wrapped.split_at(NONCE_LEN);
    let nonce = Nonce::try_assume_unique_for_key(nonce).map_err(|_| invalid("bad nonce"))?;
    let mut data_key = sealed.to_vec();
    let data_key = key
        .key
        .open_in_place(nonce, Aad::from(bound_to.as_bytes()), &mut data_key)
        .map_err(|_| invalid("not this agent's snapshot or a damaged key"))?;
    let mut p = [0u8; PREFIX];
    p.copy_from_slice(prefix);
    Ok(Opened(Inner::Sealed(Box::new(Segments {
        inner: r,
        key: aes_key(data_key)?,
        prefix: p,
        bound_to: bound_to.as_bytes().to_vec(),
        counter: 0,
        raw: Vec::with_capacity(FULL + 1),
        pos: 0,
        end: 0,
        carry: None,
        done: false,
    }))))
}

struct Segments<R> {
    inner: R,
    key: LessSafeKey,
    prefix: [u8; PREFIX],
    bound_to: Vec<u8>,
    counter: u32,
    /// The current segment, decrypted in place: plaintext is `raw[pos..end]`.
    raw: Vec<u8>,
    pos: usize,
    end: usize,
    /// The byte after a full segment, read to learn that it wasn't the last.
    carry: Option<u8>,
    done: bool,
}

impl<R> std::fmt::Debug for Segments<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Segments")
            .field("counter", &self.counter)
            .finish_non_exhaustive()
    }
}

impl<R: Read> Segments<R> {
    fn next_segment(&mut self) -> io::Result<()> {
        self.raw.clear();
        self.raw.extend(self.carry.take());
        fill(&mut self.inner, &mut self.raw, FULL + 1)?;
        let last = self.raw.len() <= FULL;
        if !last {
            self.carry = self.raw.pop();
        }
        if self.raw.len() < TAG {
            return Err(invalid("snapshot truncated"));
        }
        // Kept only for the final segment: telling truncation from damage needs a second try.
        let copy = (last && self.raw.len() == FULL).then(|| self.raw.clone());
        let nonce = segment_nonce(&self.prefix, self.counter, last);
        match self
            .key
            .open_in_place(nonce, Aad::from(&self.bound_to), &mut self.raw)
        {
            Ok(plain) => self.end = plain.len(),
            Err(_) => {
                if let Some(mut c) = copy {
                    let nonce = segment_nonce(&self.prefix, self.counter, false);
                    if self
                        .key
                        .open_in_place(nonce, Aad::from(&self.bound_to), &mut c)
                        .is_ok()
                    {
                        return Err(invalid("snapshot truncated"));
                    }
                }
                return Err(invalid(format!(
                    "snapshot damaged at segment {}",
                    self.counter
                )));
            }
        }
        self.pos = 0;
        self.done = last;
        self.counter = self
            .counter
            .checked_add(1)
            .ok_or_else(|| invalid("snapshot over 256 TiB"))?;
        Ok(())
    }
}

impl<R: Read> Read for Segments<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.pos == self.end {
            if self.done || buf.is_empty() {
                return Ok(0);
            }
            self.next_segment()?;
        }
        let n = buf.len().min(self.end - self.pos);
        buf[..n].copy_from_slice(&self.raw[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ring(byte: u8) -> Keyring {
        Keyring {
            current: Some(Key::from_file_contents(&[byte; 32]).unwrap()),
            ..Default::default()
        }
    }

    fn seal(data: &[u8], keys: &Keyring, bound_to: &str) -> Vec<u8> {
        let mut w = SealWriter::new(Vec::new(), keys.current.as_ref().unwrap(), bound_to).unwrap();
        w.write_all(data).unwrap();
        w.finish().unwrap()
    }

    fn open_all(sealed: &[u8], keys: &Keyring, bound_to: &str) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        open(sealed, Some(keys), bound_to)?.read_to_end(&mut out)?;
        Ok(out)
    }

    #[test]
    fn the_header_is_as_documented() {
        let keys = ring(7);
        let sealed = seal(b"", &keys, "t/u");
        let id = keys.current.as_ref().unwrap().id();
        assert_eq!(&sealed[..4], MAGIC);
        assert_eq!(sealed[4..12], id);
        assert_eq!(id[..], Sha256::digest(derive_wrapping_key(&[7u8; 32]))[..8]);
        assert_ne!(
            derive_wrapping_key(&[7u8; 32]),
            [7u8; 32],
            "the wrapping key is not the file's key"
        );
        assert_eq!(
            sealed.len(),
            4 + 8 + WRAPPED + PREFIX + TAG,
            "one empty last segment"
        );
        assert_ne!(
            seal(b"", &keys, "t/u"),
            sealed,
            "a fresh data key each time"
        );
    }

    #[test]
    fn segments_are_ordered_and_bound() {
        let keys = ring(7);
        let data: Vec<u8> = (0..3 * SEGMENT).map(|i| i as u8).collect();
        let sealed = seal(&data, &keys, "t/u");
        assert_eq!(open_all(&sealed, &keys, "t/u").unwrap(), data);
        let head = 4 + 8 + WRAPPED + PREFIX;
        let mut swapped = sealed.clone();
        let (a, b) = swapped[head..].split_at_mut(FULL);
        a.swap_with_slice(&mut b[..FULL]);
        let e = open_all(&swapped, &keys, "t/u").unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::InvalidData);
        assert!(e.to_string().contains("damaged at segment 0"), "{e}");
    }

    #[test]
    fn keys_are_32_bytes_raw_or_base64() {
        let b64 = format!(
            "  {}\n",
            base64::engine::general_purpose::STANDARD.encode([1u8; 32])
        );
        let a = Key::from_file_contents(b64.as_bytes()).unwrap();
        let b = Key::from_file_contents(&[1u8; 32]).unwrap();
        assert_eq!(a.id(), b.id());
        assert!(Key::from_file_contents(&[1u8; 16]).is_err());
        assert!(Key::from_file_contents(b"not base64 at all").is_err());
        assert!(!format!("{a:?}").contains("\\x01"), "never printed");
    }

    #[test]
    fn a_short_file_is_plaintext() {
        let mut out = Vec::new();
        open(&b"ab"[..], Some(&ring(7)), "t/u")
            .unwrap()
            .read_to_end(&mut out)
            .unwrap();
        assert_eq!(out, b"ab");
    }
}
