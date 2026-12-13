//! Tests for remote metadata DB helpers (upsert/load/delete/resolve).

use pcloudrs::api::Metadata;
use pcloudrs::db::Db;
use pcloudrs::sync::remote::{
    delete_file, delete_folder_tree, load_index, resolve_folder, upsert_metadata,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn tempdir() -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "pcloudrs-db-test-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn open_db() -> Db {
    Db::open(&tempdir().join("data.db")).unwrap()
}

fn md_file(parent: u64, name: &str, fid: u64, size: u64) -> Metadata {
    Metadata {
        fileid: Some(fid),
        parentfolderid: Some(parent),
        name: Some(name.to_string()),
        isfolder: Some(false),
        size: Some(size),
        hash: Some(0xFFFF_FFFF_FFFF_FFFF), // > i64::MAX on purpose
        created: Some(1),
        modified: Some(2),
        ..Default::default()
    }
}

fn md_folder(parent: u64, name: &str, fid: u64) -> Metadata {
    Metadata {
        folderid: Some(fid),
        parentfolderid: Some(parent),
        name: Some(name.to_string()),
        isfolder: Some(true),
        created: Some(1),
        modified: Some(2),
        ..Default::default()
    }
}

#[test]
fn upsert_and_load_roundtrip_large_hash() {
    let db = open_db();
    upsert_metadata(&db, &md_folder(0, "docs", 10)).unwrap();
    upsert_metadata(&db, &md_file(10, "big.bin", 20, 1 << 20)).unwrap();

    let idx = load_index(&db).unwrap();
    assert_eq!(idx.files.len(), 1);
    let f = &idx.files[&20];
    assert_eq!(f.name, "big.bin");
    assert_eq!(f.size, 1 << 20);
    // hash survives the u64 -> i64 -> u64 roundtrip bit-exact.
    assert_eq!(f.hash, 0xFFFF_FFFF_FFFF_FFFF);
}

#[test]
fn upsert_updates_in_place() {
    let db = open_db();
    upsert_metadata(&db, &md_file(0, "a", 1, 10)).unwrap();
    upsert_metadata(&db, &md_file(0, "a", 1, 99)).unwrap(); // same fileid, new size
    let idx = load_index(&db).unwrap();
    assert_eq!(idx.files[&1].size, 99);
    assert_eq!(idx.files.len(), 1);
}

#[test]
fn delete_file_and_folder_tree() {
    let db = open_db();
    upsert_metadata(&db, &md_folder(0, "d", 5)).unwrap();
    upsert_metadata(&db, &md_file(5, "x", 6, 1)).unwrap();
    upsert_metadata(&db, &md_file(5, "y", 7, 1)).unwrap();

    delete_file(&db, 6).unwrap();
    assert!(!load_index(&db).unwrap().files.contains_key(&6));

    delete_folder_tree(&db, 5).unwrap();
    let idx = load_index(&db).unwrap();
    assert!(!idx.files.contains_key(&7));
    assert!(!idx.folder_parent.contains_key(&5));
}

#[test]
fn resolve_folder_nested_paths() {
    let db = open_db();
    upsert_metadata(&db, &md_folder(0, "a", 1)).unwrap();
    upsert_metadata(&db, &md_folder(1, "b", 2)).unwrap();
    upsert_metadata(&db, &md_folder(2, "c", 3)).unwrap();
    let idx = load_index(&db).unwrap();

    assert_eq!(resolve_folder(&idx, "a"), Some(1));
    assert_eq!(resolve_folder(&idx, "a/b"), Some(2));
    assert_eq!(resolve_folder(&idx, "a/b/c"), Some(3));
    assert_eq!(resolve_folder(&idx, "a/b/c/d"), None);
    assert_eq!(resolve_folder(&idx, "missing"), None);
    assert_eq!(resolve_folder(&idx, ""), Some(0));
}

#[test]
fn bulk_upsert_stress() {
    let db = open_db();
    const N: u64 = 20_000;
    let t = std::time::Instant::now();
    for i in 0..N {
        upsert_metadata(&db, &md_file(0, &format!("bulk-{}.dat", i), 100_000 + i, i)).unwrap();
    }
    let insert_t = t.elapsed();
    let t = std::time::Instant::now();
    let idx = load_index(&db).unwrap();
    let load_t = t.elapsed();
    assert_eq!(idx.files.len(), N as usize);
    assert!(load_t.as_secs() < 15, "load_index slow: {:?}", load_t);
    eprintln!("bulk: {} inserts in {:?}, load_index in {:?}", N, insert_t, load_t);
}

#[test]
fn upsert_stress_mixed_folders_files() {
    let db = open_db();
    const DIRS: u64 = 200;
    const FILES_PER_DIR: u64 = 50;
    let t = std::time::Instant::now();
    for d in 0..DIRS {
        let did = 1000 + d;
        upsert_metadata(&db, &md_folder(0, &format!("dir{}", d), did)).unwrap();
        for f in 0..FILES_PER_DIR {
            upsert_metadata(
                &db,
                &md_file(did, &format!("f{}.dat", f), 10_000 + d * FILES_PER_DIR + f, f),
            )
            .unwrap();
        }
    }
    let idx = load_index(&db).unwrap();
    assert_eq!(idx.folder_parent.len(), DIRS as usize);
    assert_eq!(idx.files.len(), (DIRS * FILES_PER_DIR) as usize);
    eprintln!("mixed upsert: {} objs in {:?}", DIRS * (FILES_PER_DIR + 1), t.elapsed());
}
