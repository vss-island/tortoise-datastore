#![no_main]

libfuzzer_sys::fuzz_target!(|input: &[u8]| {
    tortoise_datastore::fuzzing::frames(input);
});
