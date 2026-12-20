// Copyright 2026 GooseFlow Developers
//
// Licensed under the Elastic License 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::fs;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::io::Write;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;

use anyhow::Result;
use anyhow::ensure;
use goose_iceberg_catalog::ObjectIO;
use goose_iceberg_catalog::s3_cas::CasObjectStore;
use goose_iceberg_catalog::s3_cas::ConditionalWrite;
use goose_iceberg_catalog::s3_cas::VersionedObject;
use sha2::Digest;
use sha2::Sha256;

pub struct LocalStore(pub PathBuf);

fn tag(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl LocalStore {
    fn resolve(&self, key: &str) -> Result<PathBuf> {
        let path = Path::new(key.strip_prefix("file://").unwrap_or(key));
        let mut current = self.0.clone();
        for part in path.strip_prefix(&self.0)?.components() {
            ensure!(matches!(part, Component::Normal(_)), "invalid object path");
            current.push(part);
            ensure!(!current.is_symlink(), "symlink in object path");
        }
        Ok(current)
    }
    // Never unlink the companion lock. All contenders must lock the same inode.
    fn change(
        &self,
        key: &str,
        expected: Option<&str>,
        data: Option<&[u8]>,
        unconditional: bool,
    ) -> Result<ConditionalWrite> {
        static LOCKS: [Mutex<()>; 256] = [const { Mutex::new(()) }; 256];
        let path = self.resolve(key)?;
        let dir = path
            .parent()
            .ok_or_else(|| anyhow::anyhow!("missing parent"))?;
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| anyhow::anyhow!("invalid name"))?;
        ensure!(path != self.0 && !name.starts_with('.'), "reserved path");
        fs::create_dir_all(dir)?;
        let mut hash = DefaultHasher::new();
        path.hash(&mut hash);
        let _guard = LOCKS[hash.finish() as usize % 256]
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let lock = dir.join(format!(".{name}.lock"));
        ensure!(!lock.is_symlink(), "invalid lock");
        let file = fs::File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock)?;
        file.lock()?;
        if !unconditional && self.get_with_etag(key)?.as_ref().map(|v| v.etag.as_str()) != expected
        {
            return Ok(ConditionalWrite::PreconditionFailed);
        }
        if let Some(bytes) = data {
            let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
            tmp.write_all(bytes)?;
            tmp.as_file().sync_all()?;
            tmp.persist(path.as_path())?;
        } else if let Err(e) = fs::remove_file(&path)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            return Err(e.into());
        }
        #[cfg(unix)]
        fs::File::open(dir)?.sync_all()?;
        Ok(ConditionalWrite::Written {
            etag: tag(data.unwrap_or_default()),
        })
    }
}
impl ObjectIO for LocalStore {
    fn validate_object_path(&self, key: &str) -> Result<()> {
        self.resolve(key).map(drop)
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        Ok(fs::read(self.resolve(key)?)?)
    }
    fn put(&self, key: &str, data: &[u8]) -> Result<()> {
        if self.put_if_not_exists(key, data)? == ConditionalWrite::PreconditionFailed {
            ensure!(self.get(key)? == data, "immutable object collision")
        }
        Ok(())
    }
}
impl CasObjectStore for LocalStore {
    fn get_with_etag(&self, key: &str) -> Result<Option<VersionedObject>> {
        match fs::read(self.resolve(key)?) {
            Ok(bytes) => Ok(Some(VersionedObject {
                etag: tag(&bytes),
                bytes,
            })),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    fn put_if_not_exists(&self, k: &str, b: &[u8]) -> Result<ConditionalWrite> {
        self.change(k, None, Some(b), false)
    }
    fn put_if_match(&self, k: &str, t: &str, b: &[u8]) -> Result<ConditionalWrite> {
        self.change(k, Some(t), Some(b), false)
    }
    fn delete(&self, k: &str) -> Result<()> {
        self.change(k, None, None, true).map(drop)
    }
    fn delete_if_match(&self, k: &str, t: &str) -> Result<ConditionalWrite> {
        self.change(k, Some(t), None, false)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        let mut pending = vec![self.resolve(prefix)?];
        let mut keys = vec![];
        while let Some(dir) = pending.pop() {
            if !dir.try_exists()? {
                continue;
            }
            for e in fs::read_dir(dir)? {
                let e = e?;
                if e.file_name().to_string_lossy().starts_with('.') {
                    continue;
                }
                let kind = e.file_type()?;
                if kind.is_dir() {
                    pending.push(e.path())
                } else if kind.is_file() {
                    keys.push(format!(
                        "{}{}",
                        if prefix.starts_with("file://") {
                            "file://"
                        } else {
                            ""
                        },
                        e.path().display()
                    ))
                }
            }
        }
        keys.sort();
        Ok(keys)
    }
}
