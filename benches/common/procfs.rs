//! Reading small procfs files without allocating, so that sampling them during a measured
//! window does not show up in the allocation counts.

use std::fs::File;
use std::io::{self, Read};
use std::path::Path;

/// Reads the whole file at `path` into `buf`.
pub fn read<'a>(path: &Path, buf: &'a mut [u8]) -> io::Result<&'a str> {
    // std puts short paths into a stack buffer for the syscall, so this does not allocate
    let mut file = File::open(path)?;
    let mut len = 0;
    loop {
        if len == buf.len() {
            return Err(io::Error::other(format!(
                "{} is larger than {} bytes",
                path.display(),
                buf.len()
            )));
        }
        match file.read(&mut buf[len..])? {
            0 => break,
            n => len += n,
        }
    }
    std::str::from_utf8(&buf[..len]).map_err(|_| malformed(path))
}

/// Error for a procfs file whose contents we could not parse.
pub fn malformed(path: &Path) -> io::Error {
    io::Error::other(format!("unexpected contents in {}", path.display()))
}
