#![allow(clippy::unwrap_used)]
use std::sync::Arc;

use baid_core::{estimate_tokens, AdapterId, EntityId, MemoryItem, NodeId, Packer, TokenBudget};
use pack::RankedPacker;

fn item(id: &str, text: &str, score: f32) -> MemoryItem {
    MemoryItem {
        id: NodeId::new(id).unwrap(),
        text: Arc::from(text),
        score,
        tokens: 1, // stale hint
        entities: Default::default(),
        as_of: None,
        source: AdapterId::new("mock").unwrap(),
    }
}

fn selected(items: &[MemoryItem]) -> Vec<String> {
    RankedPacker
        .pack(items, TokenBudget::DEFAULT)
        .items
        .iter()
        .map(|i| i.id.to_string())
        .collect()
}

#[test]
fn highest_score_wins_and_ties_keep_backend_order() {
    let items = [
        item("bad", "unknown", f32::NAN),
        item("z", "first", 1.0),
        item("a", "second", 1.0),
        item("z", "best", 2.0),
        item("b", "third", 1.0),
        item("inf", "malformed", f32::INFINITY),
    ];
    assert_eq!(selected(&items), ["z", "a", "b", "bad", "inf"]);
    let out = RankedPacker.pack(&items, TokenBudget::DEFAULT);
    assert_eq!(&*out.items[0].text, "best");
}

#[test]
fn dedupe_does_not_hide_distinct_facts() {
    let mut items = [
        item("a", "limit  10 MB", 1.0),
        item("b", " limit\t10 MB ", 2.0),
        item("c", "limit 100 MB", 1.0),
        item("d", "limit 10 Mb", 1.0),
        item("e", "limit 10 MB", 1.0),
        item("f", "limit 10 MB", 1.0),
        item("g", "limit 10 MB", 1.0),
        item("h", "not limit 10 MB", 1.0),
        item("i", "  ", 1.0),
    ];
    for it in &mut items {
        it.entities
            .extend(["x", "y"].map(|e| EntityId::new(e).unwrap()));
    }
    items[1].entities.reverse();
    items[4].entities.pop();
    items[5].source = AdapterId::new("other").unwrap();
    // Use the timestamp type already carried by MemoryItem.
    items[6].as_of = Some(std::time::SystemTime::UNIX_EPOCH.into());
    assert_eq!(selected(&items), ["b", "c", "d", "e", "f", "g", "h"]);
}

#[test]
fn oversized_items_do_not_consume_space_or_change_input() {
    let items = [
        item("a", &" cat".repeat(65), 3.0),
        item("b", &" dog".repeat(60), 2.0),
        item("c", &" cat".repeat(4), 1.0),
    ];
    let out = RankedPacker.pack(&items, TokenBudget::new(64).unwrap());
    assert_eq!((out.tokens, out.dropped, out.items.len()), (64, 1, 2));
    assert!(out
        .items
        .iter()
        .all(|x| x.tokens == estimate_tokens(&x.text)));
    assert!(items.iter().all(|x| x.tokens == 1));
}

/// The independent Lean model reads these cases. Four-byte words cost one
/// cl100k_base token including the leading space. No tokenizer in the oracle.
#[test]
fn ranking_trace() {
    let mut state = 29u32;
    let mut next = |n| {
        state = state.wrapping_mul(1664525).wrapping_add(1013904223);
        (state >> 8) % n
    };
    for case in 0..256 {
        let limit = 64 + next(160);
        let mut rows = Vec::new();
        let items: Vec<_> = (0..24)
            .map(|_| {
                let (id, score, word, cost) = (next(16), next(6), next(2), 1 + next(32));
                rows.push(format!("{id},{score},{word},{cost}"));
                let text = [" cat", " dog"][word as usize].repeat(cost as usize);
                item(&id.to_string(), &text, score as f32)
            })
            .collect();
        let p = RankedPacker.pack(&items, TokenBudget::new(limit).unwrap());
        assert!(p.tokens <= limit);
        assert_eq!(p.items.len() + p.dropped as usize, items.len());
        let kept: Vec<_> = p
            .items
            .iter()
            .map(|i| {
                let word = u8::from(i.text.starts_with(" dog"));
                format!("{},{},{},{}", i.id, i.score, word, i.tokens)
            })
            .collect();
        println!(
            "PACK|{case}|{limit}|{}|{}|{}|{}",
            rows.join(" "),
            kept.join(" "),
            p.tokens,
            p.dropped
        );
    }
}
