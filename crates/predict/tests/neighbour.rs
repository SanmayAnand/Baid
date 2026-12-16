#![allow(clippy::unwrap_used)]

use baid_core::{
    AdapterId, BackendQuery, EntityId, Key, PredictionSource, Predictor, SessionId, SessionView,
    TenantId, TenantStats,
};
use predict::{classify, Neighbour};

#[test]
fn templates_mask_known_entities_and_preserve_intent() {
    let class = |q: &str, names: &[&str]| {
        let ids: Vec<_> = names.iter().map(|s| EntityId::new(*s).unwrap()).collect();
        classify(q, ids.iter())
    };
    let acme = class("Ｓtatus of ACME?", &["account:acme"]);
    assert_eq!(acme, class("status  of βήτα", &["account:Βήτα"]));
    assert_eq!(acme, class("status of account:beta", &["account:beta"]));
    assert_ne!(acme, class("status of acme", &["project:acme"]));
    assert_ne!(acme, class("owner of acme", &["account:acme"]));
    assert_eq!(
        class("status of acme2", &[]),
        class("status of acme2", &["account:acme"])
    );
    assert_ne!(acme, class("status of {account}", &[]));
    assert_eq!(
        class("Hi Jo at Acme", &["account:acme", "person:jo@acme"]),
        class("Hi Kim at Beta", &["person:kim@beta", "account:beta"])
    );
    assert_eq!(
        class("acme", &["account:acme", "project:acme"]),
        class("acme", &["project:acme", "account:acme"])
    );
    assert!(!class("private words", &[]).as_str().contains("private"));
}

#[test]
fn neighbour_schedules() {
    let mut view = SessionView {
        tenant: TenantId::new("a").unwrap(),
        adapter: AdapterId::new("memory").unwrap(),
        session: SessionId::new("s").unwrap(),
        entities: Vec::new(),
        recent: Vec::new(),
        think_time: None,
    };
    let other = TenantId::new("b").unwrap();
    let bolt = AdapterId::new("bolt").unwrap();
    let stats = TenantStats::default();
    println!(); // Start the trace on a fresh line with single-threaded libtest.
    for code in 0..625 {
        view.entities = (0..4)
            .map(|i| code / 5_u32.pow(i) % 5)
            .filter(|id| *id != 0)
            .map(|id| EntityId::new(id.to_string()).unwrap())
            .collect();
        for k in 0..=4 {
            let candidates = Neighbour.predict(&view, &stats, k);
            let mut row = Vec::new();
            for c in &candidates {
                assert_eq!(c.source, PredictionSource::Neighbour);
                assert_eq!(c.key, Key::derive(&view.tenant, &view.adapter, &c.query));
                assert_ne!(c.key, Key::derive(&other, &view.adapter, &c.query));
                assert_ne!(c.key, Key::derive(&view.tenant, &bolt, &c.query));
                let BackendQuery::Neighbourhood {
                    entity,
                    hops: 1,
                    limit: 40,
                } = &c.query
                else {
                    panic!("expected one-hop neighbourhood");
                };
                row.push(format!("{entity}={}", (c.confidence * 1000.0) as u32));
            }
            println!("RANK {code} {k} [{}]", row.join(","));
        }
    }
}
