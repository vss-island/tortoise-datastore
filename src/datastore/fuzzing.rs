//! Damaged files for the fuzzers in `crate::fuzzing`.

use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use super::disk as fs;
use super::folder::{CacheSizes, Folder};
use super::ids::FileId;
use super::table::{self, Table};
use super::wal;
use super::{LsmEngine, Options, Record};
use crate::Result;

const SMALL: Options = Options {
    min_merge_pause: Duration::from_secs(10),
    max_recent_records: 5,
    max_recent_in_main: 15,
    max_recent_bytes: 2_000,
    max_recent_memory: 3_000,
    max_log_growth: 3_000,
    max_open_files: 2,
    max_vector_bytes: 10_000,
    max_block_bytes: 5_000,
    max_quick_merge: 10,
    recover: false,
};

/// Uses the input as the log of a store in the empty folder `dir`, with a few data files. Most
/// changes break a checksum, so an input that starts with a space gets new ones.
pub fn log(dir: &Path, input: &[u8]) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let sst = dir.join("sst");
    fs::create_dir(&sst).unwrap();
    fs::write(sst.join("00.sst"), "").unwrap();
    let folder = Folder::new(
        &sst,
        2,
        CacheSizes {
            vectors: 10_000,
            blocks: 5_000,
        },
    );
    for id in 1..=5 {
        let records =
            [("a", Some("1")), ("b", None), ("c", Some("3"))].map(|(key, value)| Record {
                key: format!("{key}{}", id % 2),
                value: value.map(Into::into),
                timestamp: id.into(),
            });
        super::tables::write_table(&folder, FileId::new(id), &records).unwrap();
    }
    let log = dir.join("wal.log");
    let bytes = match input.strip_prefix(b" ") {
        Some(lines) => wal::with_new_checksums(lines),
        None => input.to_vec(),
    };
    fs::write(&log, &bytes).unwrap();

    let _ = crate::check_store(dir);
    assert!(fs::read(&log).unwrap() == bytes, "checking changes nothing");
    let opened = LsmEngine::open_with(dir, SMALL);
    let engine = match opened {
        Ok(engine) => engine,
        Err(_) => {
            // Without an interrupted write at the end, at most.
            assert!(bytes.starts_with(&fs::read(&log).unwrap()));
            let recover = Options {
                recover: true,
                ..SMALL
            };
            match LsmEngine::open_with(dir, recover) {
                Ok(engine) => engine,
                Err(_) => return,
            }
        }
    };
    let found = runtime.block_on(async {
        let found = read(&engine).await.unwrap();
        // The thread that writes must not have panicked either.
        let main = engine.main();
        let mut key = "new".to_string();
        while main.get(key.clone()).await.unwrap().is_some() {
            key.push('+');
        }
        main.put(key.parse().unwrap(), "v".into()).await.unwrap();
        main.delete(key).await.unwrap();
        assert_eq!(read(&engine).await.unwrap(), found);
        found
    });
    drop(engine);
    let engine = LsmEngine::open_with(dir, SMALL).unwrap();
    assert_eq!(runtime.block_on(read(&engine)).unwrap(), found);
}

async fn read(engine: &LsmEngine) -> Result<Vec<(String, Vec<Record>, usize)>> {
    let mut found = Vec::new();
    for info in engine.branches() {
        let branch = engine.branch(info.name.clone());
        let all = (Bound::Unbounded, Bound::Unbounded);
        let records = branch.scan(all.0, all.1, usize::MAX).await?;
        for record in &records {
            let single = branch.get(record.key.clone()).await?;
            assert_eq!(single.as_ref(), Some(record));
        }
        let changes = branch.changes(Bound::Unbounded, usize::MAX).await?;
        found.push((info.name.to_string(), records, changes.len()));
    }
    Ok(found)
}

/// Uses the input as a data file, with new checksums if it starts with a space. Without them,
/// what is read must be what was written, so either everything can be read or there is an error.
pub fn table(dir: &Path, input: &[u8]) {
    let bytes = match input.strip_prefix(b" ") {
        Some(bytes) => table::with_new_checksums(bytes),
        None => input.to_vec(),
    };
    let folder = Folder::new(
        dir,
        2,
        CacheSizes {
            vectors: 10_000,
            blocks: 5_000,
        },
    );
    let id = FileId::FIRST;
    fs::write(folder.path_of(id), &bytes).unwrap();
    let Ok(table) = Table::open(id, &folder.path_of(id), &folder.open_files) else {
        return;
    };
    let table = Arc::new(table);
    let checked = table.check();
    let records: Result<Vec<Record>> = table.iter_from(Bound::Unbounded).collect();
    assert!(checked.is_err() || records.is_ok());
    for record in records.unwrap_or_default() {
        let _ = table.get(&record.key);
        let _ = table.iter_from(Bound::Excluded(record.key)).count();
    }
}
