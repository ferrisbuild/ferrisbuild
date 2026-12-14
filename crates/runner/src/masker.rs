//! Streaming secret masker that redacts registered secrets (and encoded
//! variants) across arbitrary network chunk boundaries.

use std::fmt;

/// Replacement bytes written in place of any matched secret.
pub const MASK: &[u8] = b"[MASKED]";

/// Streaming byte filter replacing registered secrets with [`MASK`].
///
/// Holds back trailing bytes that could be the prefix of a registered secret
/// until either the secret completes (and is redacted) or subsequent bytes
/// diverge (and the buffered bytes are flushed). Call [`Self::finish`] at EOF
/// to flush any buffered suffix.
#[derive(Clone)]
pub struct SecretMasker {
    patterns: Vec<Vec<u8>>,
    first_byte: [bool; 256],
    max_len: usize,
    pending: Vec<u8>,
}

impl fmt::Debug for SecretMasker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretMasker")
            .field("pattern_count", &self.patterns.len())
            .field("pending_len", &self.pending.len())
            .finish()
    }
}

impl Default for SecretMasker {
    fn default() -> Self {
        Self {
            patterns: Vec::new(),
            first_byte: [false; 256],
            max_len: 0,
            pending: Vec::new(),
        }
    }
}

impl SecretMasker {
    /// Creates a masker redacting the raw byte values in `secrets` (empty
    /// entries are ignored).
    pub fn new<I, B>(secrets: I) -> Self
    where
        I: IntoIterator<Item = B>,
        B: AsRef<[u8]>,
    {
        let mut masker = Self::default();
        for secret in secrets {
            masker.add_secret(secret.as_ref());
        }
        masker
    }

    /// Creates a masker registering every string in `secrets` along with its
    /// URL percent-encoded and standard base64 representations.
    pub fn with_variants<I, S>(secrets: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut masker = Self::default();
        for secret in secrets {
            masker.add_secret_with_variants(secret.as_ref());
        }
        masker
    }

    /// Registers one raw byte secret; empty slices are ignored.
    pub fn add_secret(&mut self, secret: &[u8]) {
        if secret.is_empty() || self.patterns.iter().any(|p| p.as_slice() == secret) {
            return;
        }
        self.patterns.push(secret.to_vec());
        self.patterns
            .sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        self.first_byte[usize::from(secret[0])] = true;
        self.max_len = self.max_len.max(secret.len());
    }

    /// Registers `secret` verbatim together with its URL percent-encoded and
    /// base64-encoded forms.
    pub fn add_secret_with_variants(&mut self, secret: &str) {
        if secret.is_empty() {
            return;
        }
        self.add_secret(secret.as_bytes());
        let url_encoded = percent_encode(secret.as_bytes());
        self.add_secret(url_encoded.as_bytes());
        let b64 = base64_encode(secret.as_bytes());
        self.add_secret(b64.as_bytes());
    }

    /// Whether no secrets are registered.
    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }

    /// Consumes the next chunk of stream bytes and returns the masked bytes
    /// that are safe to emit immediately.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        if self.patterns.is_empty() {
            return chunk.to_vec();
        }
        self.pending.extend_from_slice(chunk);
        self.drain(false)
    }

    /// Flushes any buffered trailing bytes at end-of-stream.
    pub fn finish(&mut self) -> Vec<u8> {
        if self.patterns.is_empty() {
            return std::mem::take(&mut self.pending);
        }
        self.drain(true)
    }

    fn drain(&mut self, eof: bool) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.pending.len());
        let mut pos = 0;
        let len = self.pending.len();
        while pos < len {
            let byte = self.pending[pos];
            if !self.first_byte[usize::from(byte)] {
                out.push(byte);
                pos += 1;
                continue;
            }
            let slice = &self.pending[pos..];
            if !eof && self.is_proper_prefix_of_any(slice) {
                break;
            }
            if let Some(matched) = self
                .patterns
                .iter()
                .find(|pat| slice.starts_with(pat.as_slice()))
            {
                out.extend_from_slice(MASK);
                pos += matched.len();
            } else {
                out.push(byte);
                pos += 1;
            }
        }
        self.pending.drain(..pos);
        out
    }

    fn is_proper_prefix_of_any(&self, slice: &[u8]) -> bool {
        if slice.len() >= self.max_len {
            return false;
        }
        self.patterns
            .iter()
            .any(|pat| pat.len() > slice.len() && pat.starts_with(slice))
    }
}

fn percent_encode(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(bytes.len());
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            encoded.push(byte as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_secrets_split_across_arbitrary_chunk_boundaries() {
        let secret = "ghp_superSecretToken123";
        let input = format!("before {secret} middle ghp_not_secret tail {secret}");
        let expected = "before [MASKED] middle ghp_not_secret tail [MASKED]";
        for chunk_size in [1, 2, 3, 5, 7, 13, 64] {
            let mut masker = SecretMasker::new([secret]);
            let mut output = Vec::new();
            for chunk in input.as_bytes().chunks(chunk_size) {
                output.extend_from_slice(&masker.push(chunk));
            }
            output.extend_from_slice(&masker.finish());
            assert_eq!(
                String::from_utf8(output).unwrap(),
                expected,
                "chunk_size={chunk_size}"
            );
        }
    }

    #[test]
    fn prefers_longest_match_when_prefix_overlapping_secrets_are_split() {
        let mut masker = SecretMasker::new(["tok", "tok_extended_secret"]);
        let mut out = Vec::new();
        out.extend_from_slice(&masker.push(b"val=tok"));
        out.extend_from_slice(&masker.push(b"_extended_secret!"));
        out.extend_from_slice(&masker.push(b" short=tok "));
        out.extend_from_slice(&masker.finish());
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "val=[MASKED]! short=[MASKED] "
        );
    }

    #[test]
    fn masks_url_encoded_and_base64_variants_and_handles_empty_masker() {
        let secret = "p@ss/word+1";
        let url_variant = percent_encode(secret.as_bytes());
        let b64_variant = base64_encode(secret.as_bytes());
        assert_eq!(url_variant, "p%40ss%2Fword%2B1");
        assert_eq!(b64_variant, "cEBzcy93b3JkKzE=");

        let mut masker = SecretMasker::with_variants([secret]);
        let mut out = Vec::new();
        let line = format!("raw={secret} url={url_variant} b64={b64_variant}\n");
        for chunk in line.as_bytes().chunks(4) {
            out.extend_from_slice(&masker.push(chunk));
        }
        out.extend_from_slice(&masker.finish());
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "raw=[MASKED] url=[MASKED] b64=[MASKED]\n"
        );

        let mut empty = SecretMasker::new([""; 0]);
        assert!(empty.is_empty());
        assert_eq!(empty.push(b"plain"), b"plain");
        assert!(empty.finish().is_empty());

        let mut debug_masker = SecretMasker::with_variants([secret]);
        let _ = debug_masker.push(b"p@ss");
        let rendered = format!("{debug_masker:?}");
        assert!(rendered.contains("pattern_count"));
        assert!(rendered.contains("pending_len"));
        assert!(!rendered.contains("p@ss"));
        assert!(!rendered.contains(secret));
        assert!(!rendered.contains(&b64_variant));
    }
}
