//! The file operations of the storage engine. Everything that it stores goes through here.
//!
//! This is `std::fs`, except in unit tests. There, a test can put a `Disk` in charge of a
//! folder, which makes operations fail and works out what a power loss would leave.

#[cfg(not(test))]
mod real {
    pub use std::fs::{
        copy, create_dir, create_dir_all, hard_link, metadata, read, read_dir, remove_dir_all,
        remove_file, rename, write, File, OpenOptions,
    };

    #[cfg(unix)]
    pub fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
        std::os::unix::fs::FileExt::read_exact_at(file, buf, offset)
    }

    #[cfg(windows)]
    pub fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
        while !buf.is_empty() {
            let read = std::os::windows::fs::FileExt::seek_read(file, buf, offset)?;
            if read == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            buf = &mut buf[read..];
            offset += read as u64;
        }
        Ok(())
    }
}

#[cfg(test)]
mod simulated;

#[cfg(not(test))]
pub use real::*;
#[cfg(test)]
pub use simulated::*;
