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

mod space {
    /// How many bytes can still be written to the disk that has this folder. `None` if that isn't
    /// known.
    #[cfg(unix)]
    pub fn free_space(dir: &std::path::Path) -> Option<u64> {
        use std::os::unix::ffi::OsStrExt;
        let dir = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
        // SAFETY: all fields are numbers, for which zero is valid.
        let mut found: libc::statvfs = unsafe { std::mem::zeroed() };
        // SAFETY: `dir` ends with a NUL, and the call only writes to `found`. Both outlive the call.
        if unsafe { libc::statvfs(dir.as_ptr(), &mut found) } != 0 {
            return None;
        }
        // The types differ between systems.
        #[allow(clippy::unnecessary_cast)]
        Some((found.f_bavail as u64).saturating_mul(found.f_frsize as u64))
    }

    #[cfg(not(unix))]
    pub fn free_space(_: &std::path::Path) -> Option<u64> {
        None
    }
}

#[cfg(not(test))]
pub use real::*;
#[cfg(test)]
pub use simulated::*;
#[cfg(not(test))]
pub use space::free_space;
