// Copyright 2026 s1 Developers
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

//! Offline bucket snapshots and portable snapshot bundles.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Read as _};
use std::path::{Component, Path, PathBuf};

use crate::metadata;
use hashcrew::xxhash::Xxh3_128;
use serde::{Deserialize, Serialize};
use tempfile::{NamedTempFile, TempDir};

pub const DIRECTORY: &str = ".snapshots";

pub fn run(mut args: impl Iterator<Item = String>) -> io::Result<()> {
    let command = args.next().ok_or_else(usage)?;
    let mut root = None;
    let mut paths = Vec::new();
    while let Some(arg) = args.next() {
        if arg == "--root" && root.is_none() {
            root = Some(PathBuf::from(args.next().ok_or_else(usage)?));
        } else {
            paths.push(arg);
        }
    }
    let root = root.ok_or_else(usage)?;
    match (command.as_str(), paths.as_slice()) {
        ("create", [name]) => create(&root, name),
        ("list", []) => {
            for name in list(&root)? {
                println!("{name}");
            }
            Ok(())
        }
        ("restore", [name]) => restore(&root, name),
        ("pack", [name, output]) => pack(&root, name, Path::new(output)),
        ("unpack", [input]) => unpack(&root, Path::new(input)),
        _ => Err(usage()),
    }
}

fn usage() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "usage: s1 snapshot {create NAME|list|restore NAME|pack NAME FILE|unpack FILE} --root DIR",
    )
}

fn validate_name(name: &str) -> io::Result<()> {
    if !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
    {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid snapshot name",
        ))
    }
}

fn store(root: &Path) -> io::Result<PathBuf> {
    let snapshot_dir = root.join(DIRECTORY);
    fs::create_dir_all(&snapshot_dir)?;
    if !fs::symlink_metadata(&snapshot_dir)?.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "snapshot directory is not a directory",
        ));
    }
    Ok(snapshot_dir)
}

fn snapshot_path(root: &Path, name: &str) -> io::Result<PathBuf> {
    validate_name(name)?;
    let store = root.join(DIRECTORY);
    let snapshot = store.join(name);
    let objects = snapshot.join("objects");
    if [&store, &snapshot, &objects]
        .iter()
        .all(|path| fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir()))
    {
        Ok(objects)
    } else {
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            "snapshot does not exist",
        ))
    }
}

fn list(root: &Path) -> io::Result<Vec<String>> {
    let directory = root.join(DIRECTORY);
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry?;
        if let Ok(name) = entry.file_name().into_string()
            && entry.file_type()?.is_dir()
            && validate_name(&name).is_ok()
        {
            names.push(name);
        }
    }
    names.sort_unstable();
    Ok(names)
}

fn create(root: &Path, name: &str) -> io::Result<()> {
    create_with(root, name, clone_object)
}

type CloneObject = fn(&Path, &Path) -> io::Result<()>;

fn create_with(root: &Path, name: &str, clone: CloneObject) -> io::Result<()> {
    validate_name(name)?;
    let directory = store(root)?;
    let staged = stage(&directory)?;
    let objects = staged.path().join("objects");
    fs::create_dir(&objects)?;
    clone_tree(root, &objects, clone)?;
    publish(staged, &directory, name)
}

fn stage(directory: &Path) -> io::Result<TempDir> {
    tempfile::Builder::new()
        .prefix(".partial-")
        .tempdir_in(directory)
}

fn publish(staged: TempDir, directory: &Path, name: &str) -> io::Result<()> {
    let destination = directory.join(name);
    crate::sync_data_root(staged.path())?;
    // Every snapshot contains an objects directory. A rename cannot overwrite
    // a previously published nonempty snapshot.
    fs::rename(staged.path(), destination)?;
    File::open(directory)?.sync_all()?;
    if let Some(parent) = directory.parent() {
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

/// Restore a snapshot with the server stopped. Stage all objects before moving any
/// existing entry. Keep the old tree if the filesystem also fails while rolling back.
pub fn restore(root: &Path, name: &str) -> io::Result<()> {
    restore_with(root, name, clone_object)
}

fn restore_with(root: &Path, name: &str, clone: CloneObject) -> io::Result<()> {
    let snapshot = snapshot_path(root, name)?;
    let directory = store(root)?;
    let staged = stage(&directory)?;
    clone_tree(&snapshot, staged.path(), clone)?;
    let old_entries = fs::read_dir(root)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<io::Result<Vec<_>>>()?;
    let new_entries = fs::read_dir(staged.path())?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<io::Result<Vec<_>>>()?;
    let backup = tempfile::Builder::new()
        .prefix(".restore-old-")
        .tempdir_in(&directory)?
        .keep();
    let mut saved = Vec::new();
    let mut installed = Vec::new();

    let restore = (|| {
        for name in old_entries
            .iter()
            .filter(|name| name.as_os_str() != DIRECTORY)
        {
            fs::rename(root.join(name), backup.join(name))?;
            saved.push(name);
        }
        for name in &new_entries {
            fs::rename(staged.path().join(name), root.join(name))?;
            installed.push(name);
        }
        File::open(root)?.sync_all()
    })();

    if let Err(original) = restore {
        let mut rollback_failed = false;
        for name in installed.into_iter().rev() {
            rollback_failed |= fs::rename(root.join(name), staged.path().join(name)).is_err();
        }
        for name in saved.into_iter().rev() {
            if root.join(name).symlink_metadata().is_ok() {
                rollback_failed = true;
            } else {
                rollback_failed |= fs::rename(backup.join(name), root.join(name)).is_err();
            }
        }
        if rollback_failed {
            return Err(io::Error::other(format!(
                "restore failed ({original}); previous entries are in {}",
                backup.display()
            )));
        }
        fs::remove_dir_all(backup)?;
        return Err(original);
    }

    fs::remove_dir_all(backup)
}

fn internal(name: &str) -> bool {
    name == DIRECTORY || name.starts_with(".tmp-") || name.starts_with(".multipart-")
}

fn walk(
    root: &Path,
    relative: &Path,
    visitor: &mut impl FnMut(&Path, bool) -> io::Result<()>,
) -> io::Result<()> {
    for entry in fs::read_dir(root.join(relative))? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "object key is not UTF-8",
            ));
        };
        if internal(name) {
            continue;
        }
        let child = relative.join(name);
        let kind = entry.file_type()?;
        if kind.is_dir() {
            visitor(&child, true)?;
            walk(root, &child, visitor)?;
        } else if kind.is_file() {
            visitor(&child, false)?;
        } else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{} is not an object file", child.display()),
            ));
        }
    }
    Ok(())
}

fn clone_tree(source: &Path, target: &Path, clone: CloneObject) -> io::Result<()> {
    walk(source, Path::new(""), &mut |key, directory| {
        let dest = target.join(key);
        if directory {
            fs::create_dir(dest)
        } else {
            clone(&source.join(key), &dest)
        }
    })
}

fn clone_object(source: &Path, dest: &Path) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let input = File::open(source)?;
        let output = File::options().write(true).create_new(true).open(dest)?;
        let clone = rustix::fs::ioctl_ficlone(&output, &input);
        drop(output);
        if clone.is_ok() {
            return metadata::save(dest, &metadata::load(&input)?);
        }
        fs::remove_file(dest)?;
    }
    #[cfg(target_vendor = "apple")]
    {
        let input = File::open(source)?;
        if rustix::fs::fclonefileat(
            &input,
            rustix::fs::CWD,
            dest,
            rustix::fs::CloneFlags::empty(),
        )
        .is_ok()
        {
            return Ok(());
        }
    }
    // A published object inode must remain immutable. PUT and multipart completion
    // write private temporary files and publish by rename; deleting a key unlinks it.
    // An in-place write would also modify every snapshot referring to this inode.
    fs::hard_link(source, dest)
}

const FORMAT: u32 = 1;
const MANIFEST: &str = "manifest.json";

#[derive(Serialize, Deserialize)]
struct Manifest {
    format: u32,
    name: String,
    objects: BTreeMap<String, Digest>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    headers: BTreeMap<String, metadata::Fields>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
struct Digest {
    bytes: u64,
    xxh3_128: String,
}

struct Hashed<R> {
    reader: R,
    bytes: u64,
    hash: Xxh3_128,
}

impl<R> Hashed<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            bytes: 0,
            hash: Xxh3_128::new(),
        }
    }

    fn digest(&self) -> Digest {
        Digest {
            bytes: self.bytes,
            xxh3_128: format!("{:032x}", self.hash.digest()),
        }
    }
}

impl<R: io::Read> io::Read for Hashed<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let read = self.reader.read(buffer)?;
        self.hash.update(&buffer[..read]);
        self.bytes += read as u64;
        Ok(read)
    }
}

fn pack(root: &Path, name: &str, output: &Path) -> io::Result<()> {
    let snapshot = snapshot_path(root, name)?;
    let directory = output
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut staged = NamedTempFile::new_in(directory)?;
    let mut manifest = Manifest {
        format: FORMAT,
        name: name.to_owned(),
        objects: BTreeMap::new(),
        headers: BTreeMap::new(),
    };
    let mut archive = tar::Builder::new(staged.as_file_mut());
    walk(&snapshot, Path::new(""), &mut |key, is_dir| {
        let destination = Path::new("objects").join(key);
        if is_dir {
            return archive.append_dir(destination, snapshot.join(key));
        }
        let source = File::open(snapshot.join(key))?;
        let fields = metadata::load(&source)?;
        if !fields.is_empty() {
            manifest
                .headers
                .insert(key.to_string_lossy().into_owned(), fields);
        }
        let mut data = Hashed::new(source);
        let mut header = tar::Header::new_gnu();
        header.set_metadata(&data.reader.metadata()?);
        archive.append_data(&mut header, destination, &mut data)?;
        manifest
            .objects
            .insert(key.to_string_lossy().into_owned(), data.digest());
        Ok(())
    })?;

    let serialized = serde_json::to_vec(&manifest)?;
    let mut header = tar::Header::new_gnu();
    header.set_size(serialized.len() as u64);
    header.set_mode(0o644);
    archive.append_data(&mut header, MANIFEST, serialized.as_slice())?;
    archive.finish()?;
    drop(archive);
    crate::sync_data_root(&snapshot)?;
    staged.as_file().sync_all()?;
    staged
        .persist_noclobber(output)
        .map_err(|error| error.error)?;
    File::open(directory)?.sync_all()
}

fn unpack(root: &Path, input: &Path) -> io::Result<()> {
    let directory = store(root)?;
    let staged = stage(&directory)?;
    let data_dir = staged.path().join("objects");
    fs::create_dir(&data_dir)?;
    let mut archive = tar::Archive::new(File::open(input)?);
    let mut manifest = None;
    let mut objects = BTreeMap::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        let kind = entry.header().entry_type();
        if path == Path::new(MANIFEST) && kind.is_file() && manifest.is_none() {
            let mut contents = Vec::new();
            entry.read_to_end(&mut contents)?;
            manifest = Some(serde_json::from_slice::<Manifest>(&contents)?);
            continue;
        }
        let relative = path.strip_prefix("objects").map_err(|_| invalid_bundle())?;
        if relative.as_os_str().is_empty() || relative.components().any(|component| {
            !matches!(component, Component::Normal(name) if name.to_str().is_some_and(|name| !internal(name)))
        }) {
            return Err(invalid_bundle());
        }
        let output = data_dir.join(relative);
        if kind.is_dir() {
            fs::create_dir_all(output)?;
        } else if kind.is_file() {
            if let Some(parent) = output.parent() {
                fs::create_dir_all(parent)?;
            }
            let mut file = File::options().write(true).create_new(true).open(output)?;
            let mut data = Hashed::new(entry);
            io::copy(&mut data, &mut file)?;
            objects.insert(relative.to_string_lossy().into_owned(), data.digest());
        } else {
            return Err(invalid_bundle());
        }
    }
    let manifest = manifest.ok_or_else(invalid_bundle)?;
    validate_name(&manifest.name)?;
    if manifest.format != FORMAT || manifest.objects != objects {
        return Err(invalid_bundle());
    }
    for (key, fields) in manifest.headers {
        if !objects.contains_key(&key) {
            return Err(invalid_bundle());
        }
        metadata::save(&data_dir.join(key), &fields)?;
    }
    publish(staged, &directory, &manifest.name)
}

fn invalid_bundle() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "snapshot bundle paths or checksums did not match the manifest",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hard_linked_snapshot_survives_a_service_put_after_restore() {
        use std::os::unix::fs::MetadataExt;
        use std::sync::Arc;

        let root = tempfile::tempdir().unwrap();
        let key = root.path().join("obj");
        fs::write(&key, b"baseline").unwrap();
        let hard_link: CloneObject = |src, dst| fs::hard_link(src, dst);
        create_with(root.path(), "base", hard_link).unwrap();
        restore_with(root.path(), "base", hard_link).unwrap();
        let saved = snapshot_path(root.path(), "base").unwrap().join("obj");
        let inode = fs::metadata(&saved).unwrap().ino();
        assert_eq!(fs::metadata(&key).unwrap().ino(), inode);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let config = crate::Config {
            root: root.path().to_owned(),
            bucket: "bench".into(),
            faults: Default::default(),
            min_part_size: 0,
        };
        let server = tokio::spawn(crate::serve_until(
            config,
            listener,
            Arc::new(crate::Stats::new()),
            async {
                shutdown.await.unwrap();
            },
        ));
        let response = reqwest::Client::new()
            .put(format!("http://{addr}/bench/obj"))
            .header("Connection", "close")
            .body("replacement")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        stop.send(()).unwrap();
        server.await.unwrap().unwrap();

        assert_ne!(fs::metadata(&key).unwrap().ino(), inode);
        assert_eq!(fs::read(&key).unwrap(), b"replacement");
        assert_eq!(fs::read(&saved).unwrap(), b"baseline");
        restore_with(root.path(), "base", hard_link).unwrap();
        assert_eq!(fs::read(key).unwrap(), b"baseline");
    }

    #[test]
    fn restore_and_pack_reconstruct_the_frozen_tree() {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("tables")).unwrap();
        fs::write(root.path().join("tables/data"), b"original").unwrap();
        let fields = metadata::Fields::from([("content-type".to_owned(), "text/plain".to_owned())]);
        metadata::save(&root.path().join("tables/data"), &fields).unwrap();
        create(root.path(), "baseline").unwrap();
        assert_eq!(list(root.path()).unwrap(), vec!["baseline"]);

        fs::write(root.path().join("tables/replacement"), b"changed").unwrap();
        fs::rename(
            root.path().join("tables/replacement"),
            root.path().join("tables/data"),
        )
        .unwrap();
        fs::write(root.path().join("exchange"), b"temporary").unwrap();
        restore(root.path(), "baseline").unwrap();
        assert_eq!(
            fs::read(root.path().join("tables/data")).unwrap(),
            b"original"
        );
        assert!(!root.path().join("exchange").exists());

        let bundle = root.path().join("baseline.tar");
        pack(root.path(), "baseline", &bundle).unwrap();
        let other = tempfile::tempdir().unwrap();
        unpack(other.path(), &bundle).unwrap();
        restore(other.path(), "baseline").unwrap();
        assert_eq!(
            fs::read(other.path().join("tables/data")).unwrap(),
            b"original"
        );

        assert_eq!(
            metadata::load(&File::open(other.path().join("tables/data")).unwrap()).unwrap(),
            fields
        );
        let mut data = fs::read(&bundle).unwrap();
        let offset = data
            .windows(b"original".len())
            .position(|bytes| bytes == b"original")
            .unwrap();
        data[offset] = b'X';
        fs::write(&bundle, data).unwrap();
        let corrupt = tempfile::tempdir().unwrap();
        assert!(unpack(corrupt.path(), &bundle).is_err());
        assert!(list(corrupt.path()).unwrap().is_empty());
    }
}
