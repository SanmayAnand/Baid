//! Token counting shared by the packer and direct replay (G33).

/// The encoding used by the packer and the benchmark harness.
pub const TOKENIZER: &str = "cl100k_base";

/// Counts the ordinary tokens of one item's text, without chat framing.
///
/// The original function name is retained for callers. Literal special-token
/// strings in untrusted memory are plain text. The vocabulary is embedded and
/// shared by all threads. Counts exceeding the API's range saturate at u32::MAX.
pub fn estimate_tokens(text: &str) -> u32 {
    let count = tiktoken_rs::cl100k_base_singleton().count_ordinary(text);
    u32::try_from(count).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_cl100k_base_encode_ordinary() {
        // Reference counts from Python tiktoken, independent of the Rust BPE.
        for (text, count) in [
            ("", 0),
            ("hello world", 2),
            ("ééé", 3),
            ("नमस्ते दुनिया", 13),
            ("বাংলা", 7),
            ("こんにちは世界", 4),
            ("😃🚀", 5),
            ("I'm here!", 4),
            ("<|endoftext|>", 7),
            ("  \r\n\t", 2),
            ("antidisestablishmentarianism", 6),
        ] {
            assert_eq!(estimate_tokens(text), count, "{text:?}");
        }
        assert_eq!(estimate_tokens(&"x".repeat(400)), 50);
    }
}
