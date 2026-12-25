use koldstore_common::{
    ChangeSource, ColdRow, HotRow, LogicalPk, MirrorChange, MirrorOperation, PkColumn, RowImage,
    ScopeKey, SeqId,
};
use koldstore_merge::{
    changes_since, resolve_rows, resolve_rows_owned, tombstone_required, ChangeCursor,
    MirrorOverlay, NewestFirstWinnerResolver, SeenKeyError, SeenSpill, TombstoneDecision,
};
use serde_json::json;

fn pk(id: i64) -> LogicalPk {
    let columns = vec![PkColumn::new("id").unwrap()];
    LogicalPk::from_json_object(&json!({"id": id}), &columns).unwrap()
}

fn hot(id: i64, seq: i64, deleted: bool, body: &str) -> HotRow {
    HotRow {
        pk: pk(id),
        scope_key: None,
        seq: SeqId::new(seq).unwrap(),
        deleted,
        row_image: RowImage::from_json_value(json!({"id": id, "body": body})),
    }
}

fn cold(id: i64, seq: i64, deleted: bool, body: &str) -> ColdRow {
    ColdRow {
        pk: pk(id),
        scope_key: None,
        seq: SeqId::new(seq).unwrap(),
        deleted,
        schema_version: 1,
        row_image: RowImage::from_json_value(json!({"id": id, "body": body})),
    }
}

#[test]
fn streaming_resolver_preserves_hot_batch_encounter_order() {
    let winners = NewestFirstWinnerResolver::default()
        .resolve_hot_batch(vec![
            hot(9, 30, false, "hot-9"),
            hot(8, 30, false, "hot-8"),
            hot(7, 30, false, "hot-7"),
            hot(1, 30, false, "hot-1"),
        ])
        .expect("hot batch");
    let bodies = winners
        .iter()
        .map(|row| row.row_image["body"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(bodies, vec!["hot-9", "hot-8", "hot-7", "hot-1"]);
}

#[test]
fn resolver_selects_newest_row_per_pk_and_hot_wins_exact_tie() {
    let rows = resolve_rows(
        &[hot(1, 10, false, "hot"), hot(2, 5, false, "hot-2")],
        &[cold(1, 9, false, "old"), cold(2, 5, false, "cold-2")],
    );

    assert_eq!(rows.len(), 2);
    let by_id: std::collections::BTreeMap<_, _> = rows
        .into_iter()
        .map(|row| (row.pk_json["id"].as_i64().unwrap(), row))
        .collect();

    let row1 = by_id.get(&1).expect("pk 1");
    assert_eq!(row1.source, koldstore_merge::RowSource::Hot);
    assert_eq!(row1.seq.get(), 10);
    assert_eq!(row1.row_image.to_json(), json!({"id": 1, "body": "hot"}));

    let row2 = by_id.get(&2).expect("pk 2");
    assert_eq!(row2.source, koldstore_merge::RowSource::Hot);
    assert_eq!(row2.seq.get(), 5);
    assert_eq!(row2.row_image.to_json(), json!({"id": 2, "body": "hot-2"}));
}

#[test]
fn borrowed_and_owned_resolution_produce_identical_winners() {
    let hot_rows = vec![
        hot(1, 20, false, "hot-winner"),
        hot(2, 30, true, "hot-delete"),
    ];
    let cold_rows = vec![
        cold(1, 10, false, "cold-loser"),
        cold(2, 20, false, "masked-by-delete"),
        cold(3, 15, false, "cold-winner"),
    ];

    let mut borrowed = resolve_rows(&hot_rows, &cold_rows);
    let mut owned = resolve_rows_owned(hot_rows, cold_rows);
    borrowed.sort_by_key(|row| row.pk_json.to_string());
    owned.sort_by_key(|row| row.pk_json.to_string());

    assert_eq!(borrowed, owned);
}

#[test]
fn resolver_emits_at_most_one_visible_winner_per_pk() {
    let rows = resolve_rows(
        &[hot(1, 12, false, "hot"), hot(2, 1, false, "hot-2")],
        &[
            cold(1, 10, false, "old-1"),
            cold(1, 11, false, "newer-cold-1"),
            cold(2, 2, false, "cold-2"),
        ],
    );

    assert_eq!(rows.len(), 2);
    let by_id: std::collections::BTreeMap<_, _> = rows
        .into_iter()
        .map(|row| (row.pk_json["id"].as_i64().unwrap(), row))
        .collect();
    assert_eq!(by_id.keys().copied().collect::<Vec<_>>(), vec![1_i64, 2]);
    assert_eq!(
        by_id.get(&1).unwrap().row_image.to_json(),
        json!({"id": 1, "body": "hot"})
    );
    assert_eq!(
        by_id.get(&2).unwrap().row_image.to_json(),
        json!({"id": 2, "body": "cold-2"})
    );
}

#[test]
fn resolver_masks_deleted_winners() {
    let rows = resolve_rows(&[hot(1, 11, true, "deleted")], &[cold(1, 10, false, "old")]);

    assert!(rows.is_empty());
}

#[test]
fn streaming_resolver_keeps_newest_winner_across_payload_batches() {
    let mut resolver = NewestFirstWinnerResolver::new([pk(4)]);

    let hot_rows = resolver
        .resolve_hot_batch(vec![hot(1, 30, false, "hot")])
        .unwrap();
    assert_eq!(hot_rows.len(), 1);
    assert_eq!(hot_rows[0].row_image["body"].as_str(), Some("hot"));

    let newer_cold = resolver
        .resolve_cold_batch(vec![
            cold(1, 20, false, "shadowed-by-hot"),
            cold(2, 20, false, "newer-cold"),
            cold(3, 19, true, "deleted"),
            cold(4, 18, false, "masked-by-mirror"),
        ])
        .unwrap();
    assert_eq!(newer_cold.len(), 1);
    assert_eq!(newer_cold[0].row_image["body"].as_str(), Some("newer-cold"));

    let older_cold = resolver
        .resolve_cold_batch(vec![
            cold(2, 10, false, "older-duplicate"),
            cold(3, 9, false, "older-before-delete"),
            cold(5, 8, false, "old-only"),
        ])
        .unwrap();
    assert_eq!(older_cold.len(), 1);
    assert_eq!(older_cold[0].row_image["body"].as_str(), Some("old-only"));
    assert_eq!(resolver.seen_key_count(), 5);
}

#[test]
fn streaming_resolver_resolves_duplicates_inside_one_overlapping_batch() {
    let mut resolver = NewestFirstWinnerResolver::default();

    let rows = resolver
        .resolve_cold_batch(vec![
            cold(1, 10, false, "old"),
            cold(1, 20, false, "new"),
            cold(2, 30, false, "live"),
            cold(2, 31, true, "deleted"),
        ])
        .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].row_image["body"].as_str(), Some("new"));
    assert_eq!(resolver.seen_key_count(), 2);
}

#[test]
fn streaming_resolver_mirror_mask_applies_after_live_hot_winners() {
    let mut resolver = NewestFirstWinnerResolver::default();

    let hot_rows = resolver
        .resolve_hot_batch(vec![hot(4, 30, false, "live-hot")])
        .unwrap();
    resolver.mask_older_pks([pk(4)]).unwrap();
    let cold_rows = resolver
        .resolve_cold_batch(vec![cold(4, 20, false, "stale-cold")])
        .unwrap();

    assert_eq!(hot_rows.len(), 1);
    assert_eq!(hot_rows[0].row_image["body"].as_str(), Some("live-hot"));
    assert!(cold_rows.is_empty());
}

#[test]
fn mirror_overlay_masks_cold_rows_without_replacing_the_batch_allocation() {
    let overlay = MirrorOverlay::new([pk(2)]);
    let mut rows = Vec::with_capacity(8);
    rows.extend([
        cold(1, 10, false, "one"),
        cold(2, 10, false, "masked"),
        cold(3, 10, false, "three"),
    ]);
    let capacity = rows.capacity();

    let removed = overlay.retain_unmasked(&mut rows);

    assert_eq!(removed, 1);
    assert_eq!(rows.capacity(), capacity);
    assert_eq!(
        rows.iter()
            .map(|row| row.row_image["id"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        vec![1, 3]
    );
}

#[test]
fn streaming_resolver_fails_closed_when_seen_key_limit_is_exceeded() {
    let mut resolver = NewestFirstWinnerResolver::default().with_max_seen_keys(Some(2));

    let first = resolver
        .resolve_cold_batch(vec![cold(1, 10, false, "one"), cold(2, 10, false, "two")])
        .unwrap();
    assert_eq!(first.len(), 2);

    let exceeded = resolver
        .resolve_cold_batch(vec![cold(3, 9, false, "three")])
        .expect_err("third distinct key must fail closed");
    let SeenKeyError::LimitExceeded(exceeded) = exceeded else {
        panic!("expected the seen-key limit, got {exceeded}");
    };
    assert_eq!(exceeded.limit, 2);
    assert_eq!(exceeded.seen, 2);
    assert_eq!(resolver.seen_key_count(), 2);
}

#[test]
fn cold_delete_marker_masks_older_live_rows_and_newer_hot_reinsert_wins() {
    let deleted = ColdRow {
        pk: pk(1),
        scope_key: None,
        seq: SeqId::new(20).unwrap(),
        deleted: true,
        schema_version: 1,
        row_image: RowImage::from_json_value(json!({"id": 1})),
    };
    let old_live = cold(1, 10, false, "old-cold");

    assert!(resolve_rows(&[], &[old_live.clone(), deleted.clone()]).is_empty());

    let rows = resolve_rows(&[hot(1, 30, false, "reinserted")], &[old_live, deleted]);

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].source, koldstore_merge::RowSource::Hot);
    assert_eq!(rows[0].seq.get(), 30);
    assert_eq!(
        rows[0].row_image.to_json(),
        json!({"id": 1, "body": "reinserted"})
    );
}

#[test]
fn tombstone_required_only_when_cold_may_contain_pk() {
    assert_eq!(tombstone_required(true), TombstoneDecision::KeepTombstone);
    assert_eq!(tombstone_required(false), TombstoneDecision::PhysicalDelete);
}

#[test]
fn changes_since_orders_by_seq_and_detects_retention_gap() {
    let change = |seq| MirrorChange {
        table_oid: koldstore_common::TableOid::from_raw(1),
        scope_key: Some(ScopeKey::new("a").unwrap()),
        pk_json: serde_json::json!({"id": seq}),
        operation: MirrorOperation::Update,
        seq: SeqId::new(seq).unwrap(),
        deleted: false,
        row_image_json: None,
        source: ChangeSource::HotMirror,
    };

    let changes = vec![change(5), change(3), change(4)];
    let selected = changes_since(
        &changes,
        ChangeCursor {
            since_seq: 3,
            limit: 10,
        },
        Some(SeqId::new(3).unwrap()),
    )
    .unwrap();

    assert_eq!(
        selected
            .iter()
            .map(|change| change.seq.get())
            .collect::<Vec<_>>(),
        vec![4, 5]
    );
    assert!(changes_since(
        &changes,
        ChangeCursor {
            since_seq: 1,
            limit: 10,
        },
        Some(SeqId::new(4).unwrap()),
    )
    .is_err());
}

#[test]
fn bounded_mask_hides_only_cold_versions_up_to_its_seq() {
    let mut overlay = MirrorOverlay::default();
    overlay.insert_bounded(pk(1), 20);
    overlay.insert_bounded(pk(1), 15);
    overlay.insert_bounded(pk(2), 5);
    let mut rows = vec![
        cold(1, 10, false, "old one"),
        cold(1, 20, false, "old one, at the bound"),
        cold(1, 30, false, "newer one"),
        cold(2, 10, false, "two, flushed after the mask"),
        cold(3, 1, false, "unmasked"),
    ];

    let removed = overlay.retain_unmasked(&mut rows);

    assert_eq!(removed, 2);
    let bodies: Vec<_> = rows
        .iter()
        .map(|row| row.row_image["body"].as_str().unwrap())
        .collect();
    assert_eq!(
        bodies,
        ["newer one", "two, flushed after the mask", "unmasked"]
    );
    assert_eq!(overlay.bounded_len(), 2);
    assert!(
        !overlay.contains(&pk(1)),
        "a bounded mask is not an unbounded tombstone"
    );
}

#[test]
fn streaming_resolver_does_not_retain_hot_keys_outside_cold_key_range() {
    // Cold keys span 1..=10. Hot keys 11..=20 cannot collide with any cold row, so a cap of 2
    // retained identities is enough; hot key 5 (inside the range) is retained and masks cold 5.
    let mut resolver = NewestFirstWinnerResolver::default()
        .with_max_seen_keys(Some(2))
        .with_cold_key_range(1, 10);
    let hot_rows = (11..=20)
        .map(|id| hot(id, 50, false, "hot"))
        .chain([hot(5, 50, false, "hot-5")])
        .collect::<Vec<_>>();
    let hot_winners = resolver
        .resolve_hot_batch(hot_rows)
        .expect("hot batch within cap");
    assert_eq!(hot_winners.len(), 11);
    assert_eq!(resolver.seen_key_count(), 1);

    let cold_winners = resolver
        .resolve_cold_batch(vec![
            cold(5, 10, false, "cold-5"),
            cold(6, 10, false, "cold-6"),
        ])
        .expect("cold batch within cap");
    let bodies = cold_winners
        .iter()
        .map(|row| row.row_image["body"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(bodies, vec!["cold-6"]);

    // Without the range every hot key is retained and the cap trips.
    let mut capped = NewestFirstWinnerResolver::default().with_max_seen_keys(Some(2));
    assert!(capped
        .resolve_hot_batch((11..=20).map(|id| hot(id, 50, false, "hot")).collect())
        .is_err());
}

/// With a small memory budget the seen keys spill to disk, and overlapping cold batches still
/// resolve exactly as in memory: each key once, newest version, tombstones respected.
#[test]
fn spilling_resolver_matches_in_memory_resolution() {
    let dir = std::env::temp_dir().join(format!("koldstore-resolver-spill-{}", std::process::id()));
    let spill = SeenSpill {
        dir: dir.clone(),
        file_prefix: "seen".to_string(),
        memory_bytes: 1024 * 20,
        max_disk_bytes: None,
        limit_setting: "temp_file_limit".to_string(),
        on_file_closed: None,
    };
    let run = |mut resolver: NewestFirstWinnerResolver| {
        let mut out = Vec::new();
        // Hot: keys 0..3000 step 7 live, step 11 deleted (tombstones mask older cold rows).
        let hot = (0..3000i64)
            .filter(|id| id % 7 == 0 || id % 11 == 0)
            .map(|id| hot(id, 1_000_000 + id, id % 7 != 0, "hot"))
            .collect();
        out.extend(resolver.resolve_hot_batch(hot).unwrap().into_iter().map(|row| row.row_image.clone()));
        resolver.checkpoint().unwrap();
        // Five overlapping cold batches, newest first, each covering an offset key range.
        for batch in 0..5i64 {
            let rows = (batch * 400..batch * 400 + 2000)
                .map(|id| cold(id, 500_000 - batch * 10_000, false, &format!("cold-{batch}")))
                .collect();
            out.extend(resolver.resolve_cold_batch(rows).unwrap().into_iter().map(|row| row.row_image.clone()));
        }
        let spilled = resolver.spilled_key_count();
        let mut bodies = out
            .iter()
            .map(|image| (image["id"].as_i64().unwrap(), image["body"].as_str().unwrap().to_string()))
            .collect::<Vec<_>>();
        bodies.sort();
        (bodies, spilled)
    };
    let (in_memory, none_spilled) = run(NewestFirstWinnerResolver::default());
    let (spilled, spilled_keys) = run(NewestFirstWinnerResolver::default().with_spill(Some(spill)));
    assert_eq!(none_spilled, 0);
    assert!(spilled_keys > 0, "the budget must force a spill");
    assert_eq!(in_memory, spilled);
    // Each key once; key 0 is a hot winner, key 11 is deleted hot, key 1 comes from batch 0.
    let ids = spilled.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    let mut unique = ids.clone();
    unique.dedup();
    assert_eq!(ids, unique);
    assert!(spilled.contains(&(0, "hot".to_string())));
    assert!(!spilled.iter().any(|(id, _)| *id == 11));
    assert!(spilled.contains(&(1, "cold-0".to_string())));
    assert!(spilled.contains(&(2799, "cold-2".to_string())));
    assert!(spilled.contains(&(3599, "cold-4".to_string())));
    let _ = std::fs::remove_dir(&dir);
}
