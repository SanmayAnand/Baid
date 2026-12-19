//! Release-only timing probe. Supply one memory text per line on standard input.
use std::hint::black_box;
use std::io::{self, BufRead};
use std::time::Instant;

use baid_core::{AdapterId, MemoryItem, NodeId, Packer, TokenBudget};
use pack::RankedPacker;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut items = Vec::new();
    let source = AdapterId::new("probe")?;
    for (n, line) in io::stdin().lock().lines().take(200).enumerate() {
        items.push(MemoryItem {
            id: NodeId::new(n.to_string())?,
            text: line?.into(),
            score: ((n * 17) % 31) as f32,
            source: source.clone(),
            tokens: 0,
            entities: Default::default(),
            as_of: None,
        });
    }
    if items.len() != 200 {
        return Err("expected 200 lines".into());
    }
    let budget = TokenBudget::new(TokenBudget::MAX)?;
    let pack = || RankedPacker.pack(black_box(&items), budget);
    let warm = pack();
    let mut us = Vec::new();
    for _ in 0..1000 {
        let start = Instant::now();
        let result = pack();
        us.push(start.elapsed().as_micros());
        assert_eq!(result, warm);
    }
    us.sort_unstable();
    println!(
        "200 items, 1000 warm packs, {} kept, {} tokens, p50 {} us, p95 {} us, p99 {} us",
        warm.items.len(),
        warm.tokens,
        us[499],
        us[949],
        us[989]
    );
    Ok(())
}
