use super::{archive, invalid, APP, DIRECTORIES, FILES};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

const STAGE: &str = "_update_staging";
const OLD: &str = "lo2cin4bt.exe.old";

// Never follow a junction, even on an intermediate component such as plotter/web.
fn exists(path: &Path) -> io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt;
                if metadata.file_attributes() & 0x400 != 0 {
                    return Err(invalid("Update path contains a reparse point"));
                }
            }
            if metadata.is_symlink() {
                return Err(invalid("Update path contains a symbolic link"));
            }
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn validate_target(root: &Path, name: &str) -> io::Result<()> {
    let mut path = root.to_owned();
    for part in name.split('/') {
        path.push(part);
        exists(&path)?;
    }
    Ok(())
}

pub(super) fn cleanup(root: &Path) -> io::Result<()> {
    let stage = root.join(STAGE);
    let old = root.join(OLD);
    if exists(&stage)? {
        if stage.join("pending").try_exists()? {
            return Err(invalid(
                "Interrupted update. Keep the backups in _update_staging for recovery.",
            ));
        }
        fs::remove_dir_all(stage)?;
    }
    if exists(&old)? && root.join(APP).is_file() {
        fs::remove_file(old)?;
    }
    Ok(())
}

pub(super) struct Stage {
    pub path: PathBuf,
    discard: bool,
}

impl Drop for Stage {
    fn drop(&mut self) {
        if self.discard {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

impl Stage {
    pub fn create(root: &Path) -> io::Result<Self> {
        if exists(&root.join(OLD))? {
            return Err(invalid("Restart the application before updating again"));
        }
        let path = root.join(STAGE);
        fs::create_dir(&path)?;
        Ok(Self {
            path,
            discard: true,
        })
    }

    pub fn install(
        mut self,
        zip: &[u8],
        launch: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        let root = self.path.parent().unwrap();
        let fresh = self.path.join("new");
        archive::extract(zip, &fresh)?;
        let previous = self.path.join("previous");
        fs::create_dir(&previous)?;
        let pending = self.path.join("pending");
        fs::write(&pending, b"Rollback required until removed")?;
        self.discard = false;
        // All renames stay on the installation volume. Record both halves of
        // each replacement so even a failure between renames is reversible.
        let mut undo = Vec::new();
        let mut rename = |from: &Path, to: &Path| -> io::Result<()> {
            fs::create_dir_all(to.parent().unwrap())?;
            fs::rename(from, to)?;
            undo.push((to.to_owned(), from.to_owned()));
            Ok(())
        };
        let swap = (|| {
            for &name in FILES.iter().chain(DIRECTORIES) {
                let new = fresh.join(name);
                if !new.try_exists()? {
                    continue;
                }
                validate_target(root, name)?;
                let live = root.join(name);
                if exists(&live)? {
                    let backup = if name == APP {
                        root.join(OLD)
                    } else {
                        previous.join(name)
                    };
                    rename(&live, &backup)?;
                }
                rename(&new, &live)?;
            }
            fs::remove_file(&pending)?;
            launch()
        })();
        if let Err(error) = swap {
            let mut failed = false;
            for (from, to) in undo.into_iter().rev() {
                failed |= fs::rename(from, to).is_err();
            }
            if failed {
                let _ = fs::write(pending, b"Rollback failed");
                return Err(invalid(
                    "Rollback incomplete. Preserve _update_staging and lo2cin4bt.exe.old.",
                ));
            }
            self.discard = true;
            return Err(error);
        }
        Ok(())
    }
}
