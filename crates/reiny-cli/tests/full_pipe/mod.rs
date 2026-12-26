//! A pipe that takes nothing, for the tests of outputs that are not read.

use std::io::{PipeReader, PipeWriter, Write as _};
use std::os::fd::AsRawFd as _;

/// A pipe filled to the last byte. It stays so for as long as the reader is held.
pub(crate) fn full_pipe() -> std::io::Result<(PipeReader, PipeWriter)> {
    let (reader, mut writer) = std::io::pipe()?;
    let fd = writer.as_raw_fd();
    // SAFETY: `fd` is the open write end that `writer` holds.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    // SAFETY: as above.
    let set = |flags: libc::c_int| match unsafe { libc::fcntl(fd, libc::F_SETFL, flags) } {
        0 => Ok(()),
        _ => Err(std::io::Error::last_os_error()),
    };
    set(flags | libc::O_NONBLOCK)?;
    for chunk in [4096, 1] {
        while writer.write(&vec![b'x'; chunk]).is_ok() {}
    }
    set(flags & !libc::O_NONBLOCK)?;
    Ok((reader, writer))
}
