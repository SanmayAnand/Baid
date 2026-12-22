#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use baid_core::{
    AdapterId, BackendQuery, EntityId, Key, PredictionSource, QueryClass, ScoredClass, TenantId,
};
use predict::{ensemble, Model, Neighbour};

fn query(text: &str) -> Arc<BackendQuery> {
    Arc::new(BackendQuery::Search {
        text: text.into(),
        filters: Default::default(),
        limit: 20,
    })
}

#[test]
fn strongest_source_wins_before_top_k() {
    let tenant = TenantId::new("one").unwrap();
    let adapter = AdapterId::new("memory").unwrap();
    let a = QueryClass::new("a");
    let b = QueryClass::new("b");
    let mut model = Model::default();
    model.observe(Some(&a), &b);
    let stats = model.observe(Some(&b), &a);
    let history = vec![
        (b.clone(), query("new")),
        (b, query("old")),
        (a.clone(), query("current")),
    ];
    let key = Key::derive(&tenant, &adapter, &query("current"));
    let neighbours = Neighbour::candidates(&tenant, &adapter, &[EntityId::new("x").unwrap()], 1);
    let run = |k| ensemble(&key, &adapter, &a, &history, &stats, neighbours.clone(), k);
    let all = run(8);
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].source, PredictionSource::Neighbour);
    assert_eq!(all[1].source, PredictionSource::Transition);
    assert_eq!(all[1].confidence, 0.5);
    assert_eq!(all[1].query, *query("new"));
    assert_eq!(all[1].key, Key::derive(&tenant, &adapter, &query("new")));
    assert_eq!(run(1), all[..1]);
    assert!(run(0).is_empty());
    assert!(ensemble(&key, &adapter, &a, &[], &stats, vec![], 4).is_empty());
}

#[test]
fn learning_trace() {
    let mut model = Model::default();
    let classes = [0, 1, 2, 3].map(|n| QueryClass::new(n.to_string()));
    let mut prev = None;
    let weights = |row: &[ScoredClass]| {
        assert!(row.windows(2).all(|w| w[0].weight > w[1].weight
            || (w[0].weight == w[1].weight && w[0].class < w[1].class)));
        classes
            .iter()
            .map(|c| {
                row.iter()
                    .find(|x| x.class == *c)
                    .map_or(0, |x| x.weight as u32)
                    .to_string()
            })
            .collect::<Vec<_>>()
            .join(",")
    };
    let tenant = TenantId::new("one").unwrap();
    let adapter = AdapterId::new("memory").unwrap();
    let recent: Vec<_> = classes
        .iter()
        .map(|x| (x.clone(), query(x.as_str())))
        .collect();
    println!();
    for i in 0..512 {
        let class = &classes[(i * 7 + i / 5 + i / 13) % 4];
        if i % 11 == 0 {
            prev = None;
        }
        let stats = model.observe(prev, class);
        let key = Key::derive(&tenant, &adapter, &query(class.as_str()));
        let best = ensemble(&key, &adapter, class, &recent, &stats, vec![], 2);
        let order = best
            .iter()
            .map(|c| {
                let BackendQuery::Search { text, .. } = &c.query else {
                    panic!("expected search")
                };
                format!("{}={text}", c.source.as_str())
            })
            .collect::<Vec<_>>()
            .join(",");
        println!(
            "LEARN {i} {} {} [{order}]",
            weights(&stats.popular),
            weights(stats.next_after(class))
        );
        prev = Some(class);
    }
}

#[test]
fn popularity_at_the_default_threshold_survives_rounding() {
    let a = QueryClass::new("a");
    let b = QueryClass::new("b");
    let mut model = Model::default();
    for _ in 0..13 {
        model.observe(None, &b);
    }
    for _ in 0..24 {
        model.observe(None, &a);
    }
    let stats = model.observe(None, &a);
    let adapter = AdapterId::new("memory").unwrap();
    let key = Key::derive(&TenantId::new("one").unwrap(), &adapter, &query("a"));
    let result = ensemble(&key, &adapter, &a, &[(b, query("b"))], &stats, vec![], 1);
    assert_eq!(result[0].confidence, 0.35);
}
