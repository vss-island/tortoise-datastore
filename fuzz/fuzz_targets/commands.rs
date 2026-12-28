#![no_main]

libfuzzer_sys::fuzz_target!(|input: &[u8]| {
    let dir = tempfile::tempdir().unwrap();
    tortoise_datastore::fuzzing::commands(dir.path(), input);
});
