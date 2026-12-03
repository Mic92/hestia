//! Integration tests for the GHA cache client against the behavioral fake
//! backend (`tests/support/fake_gha.rs`).
//!
//! The same scenarios run against the real API in `tests/gha_real.rs`
//! (CI only, `#[ignore]` locally).

mod support;

use std::time::Duration;

use bytes::Bytes;

use hestia::gha::savemutable::SaveMutable;
use hestia::gha::twirp::{DownloadUrl, Reservation};
use hestia::gha::{Error, blob};
use support::common::store_entry;
use support::fake_gha::FakeGha;

#[tokio::test]
async fn blob_round_trip() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    // 1 MiB of patterned data: large enough to be a realistic pack blob.
    let data: Vec<u8> = (0..1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    store_entry(&twirp, &http, "pack-roundtrip", &data).await;

    let DownloadUrl::Hit { url, matched_key } =
        twirp.get_download_url("pack-roundtrip", &[]).await.unwrap()
    else {
        panic!("expected hit");
    };
    assert_eq!(matched_key, "pack-roundtrip");

    let downloaded = blob::get(&http, &url, None).await.unwrap();
    assert_eq!(downloaded.as_ref(), data.as_slice());
}

#[tokio::test]
async fn blob_range_reads() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    let data: Vec<u8> = (0..10_000u32).map(|i| (i % 256) as u8).collect();
    store_entry(&twirp, &http, "pack-range", &data).await;

    let DownloadUrl::Hit { url, .. } = twirp.get_download_url("pack-range", &[]).await.unwrap()
    else {
        panic!("expected hit");
    };

    // Interior range.
    let chunk = blob::get(&http, &url, Some(1000..2000)).await.unwrap();
    assert_eq!(chunk.as_ref(), &data[1000..2000]);

    // Range up to the last byte.
    let tail = blob::get(&http, &url, Some(9990..10_000)).await.unwrap();
    assert_eq!(tail.as_ref(), &data[9990..]);

    // 1-byte read (the GC LRU touch).
    let touch = blob::get(&http, &url, Some(0..1)).await.unwrap();
    assert_eq!(touch.as_ref(), &data[0..1]);
}

#[tokio::test]
async fn already_exists_dedup() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    store_entry(&twirp, &http, "pack-dedup", b"chunk data").await;

    // Reserving the same content-addressed key again must be a clean
    // AlreadyExists, not an error: the caller skips the upload.
    let reservation = twirp.create_cache_entry("pack-dedup").await.unwrap();
    assert_eq!(reservation, Reservation::AlreadyExists);

    // A reservation that was never finalized also blocks its key.
    let Reservation::Created { .. } = twirp.create_cache_entry("pack-pending").await.unwrap()
    else {
        panic!("expected fresh reservation");
    };
    let reservation = twirp.create_cache_entry("pack-pending").await.unwrap();
    assert_eq!(reservation, Reservation::AlreadyExists);

    // But unfinalized entries are not downloadable.
    let lookup = twirp.get_download_url("pack-pending", &[]).await.unwrap();
    assert_eq!(lookup, DownloadUrl::Miss);
}

#[tokio::test]
async fn download_miss_and_restore_key_prefix() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    assert_eq!(
        twirp.get_download_url("no-such-key", &[]).await.unwrap(),
        DownloadUrl::Miss
    );

    store_entry(&twirp, &http, "m#1", b"manifest v1").await;
    store_entry(&twirp, &http, "m#2", b"manifest v2").await;

    // Prefix restore key returns the newest matching entry.
    let DownloadUrl::Hit { matched_key, url } =
        twirp.get_download_url("m#", &["m#"]).await.unwrap()
    else {
        panic!("expected hit");
    };
    assert_eq!(matched_key, "m#2");
    let data = blob::get(&http, &url, None).await.unwrap();
    assert_eq!(data.as_ref(), b"manifest v2");
}

#[tokio::test]
async fn url_refresh_retry_on_403() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    store_entry(&twirp, &http, "pack-refresh", b"data behind expiring url").await;

    let DownloadUrl::Hit { url, .. } = twirp.get_download_url("pack-refresh", &[]).await.unwrap()
    else {
        panic!("expected hit");
    };

    // Expire all signed URLs: a plain GET must now fail with 403...
    fake.expire_urls(&http).await;
    let error = blob::get(&http, &url, None).await.unwrap_err();
    let Error::Status { status: 403, .. } = error else {
        panic!("expected 403, got {error:?}");
    };

    // ...but get_with_refresh recovers by fetching a fresh URL via Twirp.
    let twirp_ref = &twirp;
    let data = blob::get_with_refresh(&http, &url, None, async move || {
        match twirp_ref.get_download_url("pack-refresh", &[]).await? {
            DownloadUrl::Hit { url, .. } => Ok(url),
            DownloadUrl::Miss => panic!("entry vanished"),
        }
    })
    .await
    .unwrap();
    assert_eq!(data.as_ref(), b"data behind expiring url");
}

#[tokio::test]
async fn upload_url_refresh_retry_on_403() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    // Reserve, then expire the upload URL before uploading.
    let Reservation::Created { upload_url } = twirp
        .create_cache_entry("pack-upload-refresh")
        .await
        .unwrap()
    else {
        panic!("expected reservation");
    };
    fake.expire_urls(&http).await;

    let error = blob::put(&http, &upload_url, Bytes::from_static(b"payload"))
        .await
        .unwrap_err();
    let Error::Status { status: 403, .. } = error else {
        panic!("expected 403, got {error:?}");
    };

    // The fake (like the real service) cannot re-issue an upload URL for a
    // reserved key via CreateCacheEntry, so refresh goes through the test
    // injection: expire-urls only invalidates old sigs, while a fresh
    // download-URL lookup mints a new one. For uploads we just verify the
    // refresh callback is invoked and its error propagates.
    let result = blob::put_with_refresh(
        &http,
        &upload_url,
        Bytes::from_static(b"payload"),
        async move || {
            Err(Error::InvalidResponse(
                "upload URL expired and cannot be refreshed".to_string(),
            ))
        },
    )
    .await;
    let Err(Error::InvalidResponse(msg)) = result else {
        panic!("expected refresh error to propagate, got {result:?}");
    };
    assert!(msg.contains("cannot be refreshed"));
}

#[tokio::test]
async fn savemutable_versioning() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    let save = SaveMutable::new(&twirp, &http, "m").with_retry(Duration::from_millis(20), 20, 3);

    // First save: no current entry.
    let index = save
        .save(|current| {
            assert!(current.is_none());
            Ok(b"version 1".to_vec())
        })
        .await
        .unwrap();
    assert_eq!(index, 1);

    // Second save sees the first.
    let index = save
        .save(|current| {
            let current = current.expect("must see previous version");
            assert_eq!(current.index, 1);
            assert_eq!(current.data.as_ref(), b"version 1");
            Ok(b"version 2".to_vec())
        })
        .await
        .unwrap();
    assert_eq!(index, 2);

    // Load returns the newest version.
    let entry = save.load().await.unwrap().expect("entry exists");
    assert_eq!(entry.index, 2);
    assert_eq!(entry.key, "m#2");
    assert_eq!(entry.data.as_ref(), b"version 2");
}

#[tokio::test]
async fn savemutable_concurrent_writers_lose_no_updates() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    // Both writers append their marker to a JSON list. Whatever the
    // interleaving, the final manifest must contain both markers: the
    // conflict loop forces the loser to re-merge on top of the winner.
    let merge_with = |marker: &'static str| {
        move |current: Option<&hestia::gha::savemutable::MutableEntry>| {
            let mut list: Vec<String> = match current {
                None => Vec::new(),
                Some(entry) => serde_json::from_slice(&entry.data)
                    .map_err(|e| Error::InvalidResponse(e.to_string()))?,
            };
            list.push(marker.to_string());
            serde_json::to_vec(&list).map_err(|e| Error::InvalidResponse(e.to_string()))
        }
    };

    let save_a = SaveMutable::new(&twirp, &http, "m").with_retry(Duration::from_millis(20), 50, 10);
    let save_b = SaveMutable::new(&twirp, &http, "m").with_retry(Duration::from_millis(20), 50, 10);

    let (index_a, index_b) = tokio::join!(
        save_a.save(merge_with("writer-a")),
        save_b.save(merge_with("writer-b")),
    );
    let (index_a, index_b) = (index_a.unwrap(), index_b.unwrap());
    assert_ne!(index_a, index_b, "writers must land on distinct versions");

    // The newest version contains both markers.
    let final_entry = save_a.load().await.unwrap().expect("manifest exists");
    assert_eq!(final_entry.index, index_a.max(index_b));
    let list: Vec<String> = serde_json::from_slice(&final_entry.data).unwrap();
    assert!(list.contains(&"writer-a".to_string()), "final: {list:?}");
    assert!(list.contains(&"writer-b".to_string()), "final: {list:?}");
}

#[tokio::test]
async fn savemutable_skips_stale_reservation() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    // Simulate a crashed writer: m#1 is reserved but never finalized.
    let Reservation::Created { .. } = twirp.create_cache_entry("m#1").await.unwrap() else {
        panic!("expected reservation");
    };

    let save = SaveMutable::new(&twirp, &http, "m").with_retry(Duration::from_millis(10), 30, 3);
    let index = save.save(|_| Ok(b"recovered".to_vec())).await.unwrap();
    assert_eq!(index, 2, "writer must skip the dead index");

    let entry = save.load().await.unwrap().expect("entry exists");
    assert_eq!(entry.data.as_ref(), b"recovered");
}

#[tokio::test]
async fn savemutable_load_stays_consistent_across_url_refresh() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    store_entry(&twirp, &http, "m#1", b"manifest v1").await;
    store_entry(&twirp, &http, "m#2", b"manifest v2").await;

    // The first lookup lags (returns m#1) and its signed URL is born dead,
    // so the download 403s and the refresh path re-resolves — by which time
    // the lookup has caught up to m#2. Whatever load() returns, key, index
    // and data must describe the same version: a m#1 label on m#2 bytes
    // under-reports the version and recreates the conflict spin the
    // save floor exists to prevent.
    fake.set_stale_lookups_for(&http, 1).await;
    fake.dead_sigs(&http, 1).await;

    let save = SaveMutable::new(&twirp, &http, "m");
    let entry = save.load().await.unwrap().expect("entry exists");
    assert_eq!(entry.data.as_ref(), b"manifest v2");
    assert_eq!(entry.key, "m#2", "label must match the downloaded bytes");
    assert_eq!(entry.index, 2, "index must match the downloaded bytes");
}

#[tokio::test]
async fn savemutable_recovers_from_many_consecutive_dead_reservations() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    // Three writers crashed in a row at the frontier: m#1..m#3 are all
    // reserved but never finalized (e.g. a mass workflow cancellation).
    for index in 1..=3 {
        let Reservation::Created { .. } = twirp
            .create_cache_entry(&format!("m#{index}"))
            .await
            .unwrap()
        else {
            panic!("expected reservation for m#{index}");
        };
    }

    // max_attempts is exactly stale_skip_after x dead reservations (the
    // production ratio: 60 = 3 x 20). The give-up check must not fire on
    // the attempt that performs the last skip, otherwise three dead
    // reservations permanently wedge every save and the cache never heals.
    let save = SaveMutable::new(&twirp, &http, "m").with_retry(Duration::from_millis(1), 6, 2);
    let index = save.save(|_| Ok(b"recovered".to_vec())).await.unwrap();
    assert_eq!(index, 4, "writer must skip all three dead indexes");

    let entry = save.load().await.unwrap().expect("entry exists");
    assert_eq!(entry.data.as_ref(), b"recovered");
}

#[tokio::test]
async fn savemutable_regressed_lookup_after_skip_keeps_newest_base() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    store_entry(&twirp, &http, "m#1", b"v1").await;
    store_entry(&twirp, &http, "m#2", b"v2").await;

    // m#3 is reserved by a crashed writer, so the saver conflicts there
    // twice (stale_skip_after = 2) and skips it.
    let Reservation::Created { .. } = twirp.create_cache_entry("m#3").await.unwrap() else {
        panic!("expected reservation");
    };

    // Non-monotonic reads: the two lookups during the conflicts see m#2,
    // every lookup after the skip regresses to m#1. Without the base
    // ratchet the saver would merge against m#1 and finalize m#4 without
    // m#2's contents -- a lost update (docs/savemutable.als, NoLostUpdate).
    fake.set_stale_lookups_after(&http, 2, u64::MAX).await;

    let save = SaveMutable::new(&twirp, &http, "m").with_retry(Duration::from_millis(1), 10, 2);
    let index = save
        .save(|current| {
            let mut data = current.expect("a version is visible").data.to_vec();
            data.extend_from_slice(b"+w");
            Ok(data)
        })
        .await
        .unwrap();
    assert_eq!(index, 4, "saver must land right after the skipped index");

    fake.set_stale_lookups_for(&http, 0).await;
    let entry = save.load().await.unwrap().expect("entry exists");
    assert_eq!(
        entry.data.as_ref(),
        b"v2+w",
        "merge base must be the newest version ever seen, not the regressed lookup"
    );
}

#[tokio::test]
async fn savemutable_conflict_gives_up_eventually() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    // m#1 permanently reserved; stale-skip disabled (very high threshold)
    // so the writer can only retry and must eventually give up.
    let Reservation::Created { .. } = twirp.create_cache_entry("m#1").await.unwrap() else {
        panic!("expected reservation");
    };

    let save = SaveMutable::new(&twirp, &http, "m").with_retry(Duration::from_millis(1), 3, 100);
    let error = save
        .save(|_| Ok(b"never lands".to_vec()))
        .await
        .unwrap_err();
    let Error::Conflict { attempts: 3, .. } = error else {
        panic!("expected conflict error, got {error:?}");
    };
}

#[tokio::test]
async fn rest_list_pagination_and_delete() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);
    let rest = fake.rest(&http);

    // 5 packs of 100 bytes plus one unrelated entry.
    for i in 0..5 {
        store_entry(&twirp, &http, &format!("pack-{i:02}"), &[i as u8; 100]).await;
    }
    store_entry(&twirp, &http, "m#1", b"manifest").await;

    // Prefix listing paginates (fake default per_page=30, but our client
    // requests 100; force multiple pages by listing all 6 with prefix "").
    let packs = rest.list_caches("pack-").await.unwrap();
    assert_eq!(packs.len(), 5);
    assert!(packs.iter().all(|e| e.key.starts_with("pack-")));
    assert!(packs.iter().all(|e| e.size_in_bytes == 100));

    let everything = rest.list_caches("").await.unwrap();
    assert_eq!(everything.len(), 6);

    // Delete one pack; it disappears from list and Twirp lookups.
    let deleted = rest.delete_by_key("pack-03").await.unwrap();
    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0].key, "pack-03");

    let packs = rest.list_caches("pack-").await.unwrap();
    assert_eq!(packs.len(), 4);
    assert_eq!(
        twirp.get_download_url("pack-03", &[]).await.unwrap(),
        DownloadUrl::Miss
    );

    // Deleting a non-existent key is idempotent (empty result, no error).
    let deleted = rest.delete_by_key("pack-03").await.unwrap();
    assert!(deleted.is_empty());
}

#[tokio::test]
async fn rest_ref_scoping() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    // Put a PR-only key and a shared key on the PR ref, then create the same
    // shared key plus a main-only key on refs/heads/main.
    store_entry(&twirp, &http, "pack-pr", b"pr").await;
    store_entry(&twirp, &http, "pack-shared", b"pr-copy").await;
    fake.set_entry_ref("pack-pr", "refs/pull/12/merge");
    fake.set_entry_ref("pack-shared", "refs/pull/12/merge");
    store_entry(&twirp, &http, "pack-shared", b"main-copy").await;
    store_entry(&twirp, &http, "pack-main", b"main").await;

    // Unscoped client sees entries across all refs.
    let unscoped = fake.rest(&http);
    assert_eq!(unscoped.list_caches("pack-").await.unwrap().len(), 4);

    // Ref-scoped client only lists and deletes entries on its ref.
    let main_rest = unscoped.clone().with_ref("refs/heads/main");
    let listed = main_rest.list_caches("pack-").await.unwrap();
    assert_eq!(listed.len(), 2);

    // Deleting a PR-only key from main's client is a no-op.
    assert!(main_rest.delete_by_key("pack-pr").await.unwrap().is_empty());

    // Deleting a shared key removes only main's copy, leaving the PR copy.
    let deleted = main_rest.delete_by_key("pack-shared").await.unwrap();
    assert_eq!(deleted.len(), 1);
    let pr_rest = unscoped.clone().with_ref("refs/pull/12/merge");
    assert_eq!(pr_rest.list_caches("pack-").await.unwrap().len(), 2);
    assert_eq!(main_rest.list_caches("pack-").await.unwrap().len(), 1);
}

#[tokio::test]
async fn rest_delete_by_id_is_exact() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);
    let rest = fake.rest(&http);

    store_entry(&twirp, &http, "m#1", b"v1").await;
    store_entry(&twirp, &http, "m#10", b"v10").await;

    let listed = rest.list_caches("m#").await.unwrap();
    let v1 = listed.iter().find(|entry| entry.key == "m#1").unwrap();

    // Deleting m#1 by id removes only m#1 and leaves m#10 intact.
    assert!(rest.delete_by_id(v1.id).await.unwrap());
    // Deleting the same id again is idempotent (404 -> false).
    assert!(!rest.delete_by_id(v1.id).await.unwrap());

    let remaining = rest.list_caches("m#").await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].key, "m#10");
}

#[tokio::test]
async fn eviction_makes_entry_disappear() {
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    store_entry(&twirp, &http, "pack-evictme", b"soon to be gone").await;

    let DownloadUrl::Hit { url, .. } = twirp.get_download_url("pack-evictme", &[]).await.unwrap()
    else {
        panic!("expected hit");
    };

    // GitHub evicts the entry behind our back (7-day idle / quota LRU).
    fake.evict(&http, "pack-evictme").await;

    // The Twirp lookup now misses, and the old signed URL 404s: callers must
    // treat the cache as lossy and heal the manifest.
    assert_eq!(
        twirp.get_download_url("pack-evictme", &[]).await.unwrap(),
        DownloadUrl::Miss
    );
    let error = blob::get(&http, &url, None).await.unwrap_err();
    let Error::Status { status: 404, .. } = error else {
        panic!("expected 404 after eviction, got {error:?}");
    };

    // Manifest keys contain '#', which a naive URL interpolation would
    // truncate into a fragment, turning the eviction into a silent no-op.
    store_entry(&twirp, &http, "m#1", b"manifest").await;
    fake.evict(&http, "m#1").await;
    assert_eq!(
        twirp.get_download_url("m#", &["m#"]).await.unwrap(),
        DownloadUrl::Miss,
        "manifest entry must actually be evicted"
    );

    // The key can be re-uploaded after eviction (heal path).
    store_entry(&twirp, &http, "pack-evictme", b"healed").await;
    let DownloadUrl::Hit { url, .. } = twirp.get_download_url("pack-evictme", &[]).await.unwrap()
    else {
        panic!("expected hit after heal");
    };
    let data = blob::get(&http, &url, None).await.unwrap();
    assert_eq!(data.as_ref(), b"healed");
}

#[tokio::test]
async fn rest_list_honors_the_stable_created_at_sort_order() {
    // RestClient::list_caches requests sort=created_at&direction=asc
    // because GitHub's default order (last_accessed_at desc) is mutable
    // and makes page-numbered pagination skip entries. The fake must
    // honor those parameters, otherwise dropping them from the client
    // would pass the whole suite while reintroducing the hazard.
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    store_entry(&twirp, &http, "pack-old", b"a").await;
    store_entry(&twirp, &http, "pack-new", b"b").await;

    let url = format!("{}/repos/fake/repo/actions/caches", fake.base_url);
    let keys_for = |query: &'static str| {
        let http = http.clone();
        let url = url.clone();
        async move {
            let body: serde_json::Value = http
                .get(format!("{url}?{query}"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            body["actions_caches"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["key"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        }
    };

    // GitHub's default: last_accessed_at descending (newest first).
    assert_eq!(
        keys_for("key=pack-").await,
        vec!["pack-new", "pack-old"],
        "default order must be LRU-descending like the real service"
    );
    // The stable order the production client requests.
    assert_eq!(
        keys_for("key=pack-&sort=created_at&direction=asc").await,
        vec!["pack-old", "pack-new"],
        "created_at ascending must be honored"
    );
}

#[tokio::test]
async fn download_lookup_only_consults_restore_keys() {
    // Fidelity test for a production-API behavior discovered by
    // tests/gha_real.rs in CI: GetCacheEntryDownloadURL ignores the `key`
    // field for matching and only prefix-matches `restore_keys`. The
    // TwirpClient compensates by always sending the key as the first
    // restore key; this test pins the raw wire behavior of the fake so it
    // cannot silently drift back to exact-key matching.
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let twirp = fake.twirp(&http);

    store_entry(&twirp, &http, "pack-restore-only", b"data").await;

    // Raw request (bypassing TwirpClient): exact key, no restore keys.
    let url = format!(
        "{}/twirp/github.actions.results.api.v1.CacheService/GetCacheEntryDownloadURL",
        fake.base_url
    );
    let response: serde_json::Value = http
        .post(&url)
        .json(&serde_json::json!({
            "key": "pack-restore-only",
            "restore_keys": [],
            "version": hestia::gha::twirp::CACHE_VERSION,
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        response["ok"], false,
        "key-only lookup must miss, like the real service: {response}"
    );

    // Through the client (which adds the key as a restore key): hit.
    let lookup = twirp
        .get_download_url("pack-restore-only", &[])
        .await
        .unwrap();
    assert!(
        matches!(lookup, DownloadUrl::Hit { .. }),
        "client lookup must hit: {lookup:?}"
    );
}

#[tokio::test]
async fn degraded_ok_true_responses_are_rejected_not_forwarded_as_empty_urls() {
    // A degraded backend (proxy, GHES) can answer 200 {"ok": true} with the
    // URL fields missing; every response field is #[serde(default)], so
    // deserialization cannot catch it. The client must reject such bodies
    // at the protocol boundary instead of handing empty URLs downstream
    // (where they fail as misleading key-parse or URL-builder errors).
    use axum::routing::post;
    let router = axum::Router::new().route(
        "/twirp/github.actions.results.api.v1.CacheService/{method}",
        post(|| async { axum::Json(serde_json::json!({ "ok": true })) }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let http = reqwest::Client::new();
    let twirp = hestia::gha::twirp::TwirpClient::new(http.clone(), &base_url, "token");

    let error = twirp.get_download_url("m#", &["m#"]).await.unwrap_err();
    let Error::InvalidResponse(msg) = &error else {
        panic!("expected InvalidResponse, got {error:?}");
    };
    assert!(
        msg.contains("GetCacheEntryDownloadURL"),
        "error must name the RPC: {msg}"
    );

    let error = twirp.create_cache_entry("pack-x").await.unwrap_err();
    let Error::InvalidResponse(msg) = &error else {
        panic!("expected InvalidResponse, got {error:?}");
    };
    assert!(
        msg.contains("CreateCacheEntry"),
        "error must name the RPC: {msg}"
    );
}

#[tokio::test]
async fn version_salt_isolates_the_cache_namespace() {
    // A salted client must see none of the entries an unsalted client
    // wrote, and vice versa.
    let fake = FakeGha::start().await;
    let http = reqwest::Client::new();
    let unsalted = fake.twirp(&http);
    let salted = fake.twirp(&http).with_version_salt("perf-run-1");

    store_entry(&unsalted, &http, "pack-shared-key", b"production data").await;

    // The salted client misses the entry and can reserve the same key.
    assert_eq!(
        salted
            .get_download_url("pack-shared-key", &[])
            .await
            .unwrap(),
        DownloadUrl::Miss
    );
    let Reservation::Created { .. } = salted.create_cache_entry("pack-shared-key").await.unwrap()
    else {
        panic!("salted client must be able to reserve a key the unsalted client owns");
    };

    // A different salt is yet another namespace.
    let other_salt = fake.twirp(&http).with_version_salt("perf-run-2");
    assert_eq!(
        other_salt
            .get_download_url("pack-shared-key", &[])
            .await
            .unwrap(),
        DownloadUrl::Miss
    );

    // The unsalted client still sees its own entry.
    assert!(matches!(
        unsalted
            .get_download_url("pack-shared-key", &[])
            .await
            .unwrap(),
        DownloadUrl::Hit { .. }
    ));
}
