// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! File-page observations used to admit cold-read benchmarks.

use std::fs::File;
use std::io;
use std::os::fd::AsRawFd as _;

/// Count the resident pages of an opened file without faulting them into RAM.
pub fn resident_pages(file: &File) -> io::Result<u64> {
    let len = usize::try_from(file.metadata()?.len())
        .map_err(|_| io::Error::other("object exceeds the platform address size"))?;
    if len == 0 {
        return Ok(0);
    }
    // sysconf takes no pointer and returns the page size for the running process.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page_size <= 0 {
        return Err(io::Error::last_os_error());
    }
    let mut pages = vec![0_u8; len.div_ceil(page_size as usize)];
    // The mapping is never dereferenced and does not populate the cache.
    let address = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_NONE,
            libc::MAP_SHARED,
            file.as_raw_fd(),
            0,
        )
    };
    if address == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    // pages contains one byte for each page in the mapped region.
    let status = unsafe { libc::mincore(address, len, pages.as_mut_ptr().cast()) };
    let error = (status != 0).then(io::Error::last_os_error);
    // The address and length are exactly the successful mmap above.
    let unmap_status = unsafe { libc::munmap(address, len) };
    if let Some(error) = error {
        return Err(error);
    }
    if unmap_status != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(pages.into_iter().map(|page| u64::from(page & 1)).sum())
}

/// Request eviction of clean pages for one open file. Observe residency afterward
/// because the kernel treats the request as advisory.
#[cfg(target_os = "linux")]
pub fn evict(file: &File) -> io::Result<()> {
    rustix::fs::fadvise(file, 0, None, rustix::fs::Advice::DontNeed).map_err(Into::into)
}

#[cfg(not(target_os = "linux"))]
pub fn evict(_file: &File) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "per-file eviction is unavailable on this OS",
    ))
}
