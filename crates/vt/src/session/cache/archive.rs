//! Output archive creation and extraction using tar + zstd compression.

use std::{
    fs::File,
    io::{self, Read},
    path::{Component, Components},
};

use vt_path::{AbsolutePath, AbsolutePathBuf, RelativePathBuf};
use vt_str::Str;

/// Create a tar.zst archive from workspace-relative output paths and output
/// folder paths.
///
/// A regular file is stored with its contents. A symbolic link is stored as a
/// link with its target, never followed, so a link to a directory or a
/// dangling link round-trips as the task left it. A folder is stored without
/// its contents, so that extracting recreates it even when nothing is in it.
/// Paths that no longer exist are silently skipped (the task may delete
/// temporary files during execution).
///
/// # Errors
///
/// Returns an error if creating the archive file or adding entries fails.
pub fn create_output_archive(
    workspace_root: &AbsolutePath,
    output_files: &[RelativePathBuf],
    output_folders: &[RelativePathBuf],
    archive_path: &AbsolutePath,
) -> anyhow::Result<()> {
    let file = File::create(archive_path.as_path())?;
    let encoder = zstd::Encoder::new(file, 0)?.auto_finish();
    let mut builder = tar::Builder::new(encoder);

    for rel_path in output_folders {
        let metadata = match std::fs::symlink_metadata(workspace_root.join(rel_path).as_path()) {
            Ok(m) => m,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err.into()),
        };
        if metadata.is_dir() {
            let mut header = tar::Header::new_gnu();
            header.set_metadata(&metadata);
            header.set_cksum();
            builder.append_data(&mut header, rel_path.as_str(), io::empty())?;
        }
    }

    for rel_path in output_files {
        let abs_path = workspace_root.join(rel_path);
        // Skip files that no longer exist (task may delete temp files between
        // glob walk and archiving). Any other error is propagated.
        let metadata = match std::fs::symlink_metadata(abs_path.as_path()) {
            Ok(m) => m,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err.into()),
        };
        if metadata.is_file() {
            let mut file = File::open(abs_path.as_path())?;
            let mut header = tar::Header::new_gnu();
            header.set_metadata(&metadata);
            header.set_cksum();
            builder.append_data(&mut header, rel_path.as_str(), &mut file)?;
        } else if metadata.file_type().is_symlink() {
            let target = std::fs::read_link(abs_path.as_path())?;
            let mut header = tar::Header::new_gnu();
            header.set_metadata(&metadata);
            header.set_entry_type(tar::EntryType::Symlink);
            header.set_size(0);
            builder.append_link(&mut header, rel_path.as_str(), target)?;
        }
    }

    builder.finish()?;
    Ok(())
}

/// The size of the file at `path`, such as an archive, or `None` if it can't
/// be read. Only for logging.
pub fn file_size(path: &AbsolutePath) -> Option<u64> {
    std::fs::metadata(path.as_path()).ok().map(|metadata| metadata.len())
}

/// Extract a tar.zst archive, restoring files, folders and symbolic links
/// relative to workspace root.
///
/// Parent directories are created automatically. Existing files are
/// overwritten. If extracting fails part way, as when the archive breaks off,
/// the workspace is left as it was: the files and links it wrote are removed
/// and the ones it replaced are put back, so that no task finds a partial set
/// of its outputs, such as a `.tsbuildinfo` without the files it describes.
/// Folders it created stay.
///
/// # Errors
///
/// Returns an error if opening the archive or extracting entries fails.
pub fn extract_output_archive(
    workspace_root: &AbsolutePath,
    archive_path: &AbsolutePath,
) -> anyhow::Result<()> {
    let file = File::open(archive_path.as_path())?;
    let mut archive = tar::Archive::new(zstd::Decoder::new(file)?);
    // As `tar::Archive::unpack` does: the canonical root is a verbatim (`\\?\`)
    // path on Windows, which lifts the path length limit.
    let root = std::fs::canonicalize(workspace_root.as_path())
        .ok()
        .and_then(AbsolutePathBuf::new)
        .unwrap_or_else(|| workspace_root.to_absolute_path_buf());
    let mut restored = Restored::default();
    let result = unpack(&mut archive, &root, &mut restored);
    restored.finish(&root, result.is_ok());
    result
}

/// [`tar::Archive::unpack`] into `root`, adding each file and link to
/// `restored` before it is written. On Windows, a restored link whose target
/// is a directory becomes a directory link: `tar` creates every link with
/// `symlink_file` there, and Windows doesn't follow a file link to a
/// directory. Links are fixed up once every entry is unpacked, so their
/// targets exist when they are checked.
fn unpack(
    archive: &mut tar::Archive<impl Read>,
    root: &AbsolutePath,
    restored: &mut Restored,
) -> anyhow::Result<()> {
    // As `tar` does, folders come last, so that a read-only one can't keep
    // its contents from being written.
    let mut folders = Vec::new();
    for entry in archive.entries()? {
        let mut entry = entry?;
        if entry.header().entry_type().is_dir() {
            folders.push(entry);
            continue;
        }
        let Some(path) = destination(root, entry.path()?.components()) else {
            continue;
        };
        restored.add(root, path)?;
        entry.unpack_in(root.as_path())?;
    }
    folders.sort_by(|a, b| b.path_bytes().cmp(&a.path_bytes()));
    for mut folder in folders {
        folder.unpack_in(root.as_path())?;
    }
    #[cfg(windows)]
    for link in restored.written.iter().filter(|path| path.as_path().is_symlink()) {
        let target = std::fs::read_link(link.as_path())?;
        if link.parent().is_some_and(|parent| parent.join(&target).as_path().is_dir()) {
            std::fs::remove_file(link.as_path())?;
            std::os::windows::fs::symlink_dir(&target, link.as_path())?;
        }
    }
    Ok(())
}

/// Where [`tar::Entry::unpack_in`] writes the entry at the path of
/// `components` under `root`, or `None` if it skips it, as it does a path
/// with a `..` part.
fn destination(root: &AbsolutePath, components: Components<'_>) -> Option<AbsolutePathBuf> {
    let mut destination = root.to_absolute_path_buf();
    for part in components {
        match part {
            Component::Normal(part) => destination.push(part),
            Component::ParentDir => return None,
            Component::Prefix(_) | Component::RootDir | Component::CurDir => {}
        }
    }
    (destination != root).then_some(destination)
}

/// The files and links an extraction writes, and those it replaces, set
/// aside until it is done.
#[derive(Default)]
struct Restored {
    written: Vec<AbsolutePathBuf>,
    /// Each replaced path, with where it was set aside, in order.
    set_aside: Vec<(AbsolutePathBuf, AbsolutePathBuf)>,
}

impl Restored {
    /// Note that `path` is about to be written, first setting aside the file
    /// or link there, so that a failed extraction can put it back.
    fn add(&mut self, root: &AbsolutePath, path: AbsolutePathBuf) -> io::Result<()> {
        if file_or_link_in(root, &path).is_some()
            && let (Some(parent), Some(name)) = (path.parent(), path.as_path().file_name())
        {
            let mut aside = name.to_os_string();
            aside.push(
                vt_str::format!(".{}-{}.vp-restore", std::process::id(), self.set_aside.len())
                    .as_str(),
            );
            let aside = parent.join(aside);
            std::fs::rename(path.as_path(), aside.as_path())?;
            self.set_aside.push((path.clone(), aside));
        }
        self.written.push(path);
        Ok(())
    }

    /// Drop what was set aside if the extraction `succeeded`; otherwise
    /// remove what it wrote and put back what it replaced (best-effort).
    fn finish(self, root: &AbsolutePath, succeeded: bool) {
        if succeeded {
            for (_, aside) in &self.set_aside {
                remove_file_or_link(root, aside);
            }
            return;
        }
        for path in &self.written {
            remove_file_or_link(root, path);
        }
        // Newest first, so a path the archive wrote twice ends as it began.
        for (path, aside) in self.set_aside.iter().rev() {
            let _ = std::fs::rename(aside.as_path(), path.as_path());
        }
    }
}

/// The metadata of the file or link at `path` if there is one and it is in
/// `root`, which a path `tar` refused to write through a link isn't.
fn file_or_link_in(root: &AbsolutePath, path: &AbsolutePath) -> Option<std::fs::Metadata> {
    let inside = path
        .parent()
        .and_then(|parent| std::fs::canonicalize(parent.as_path()).ok())
        .is_some_and(|parent| parent.starts_with(root.as_path()));
    let metadata = std::fs::symlink_metadata(path.as_path()).ok()?;
    (inside && !metadata.is_dir()).then_some(metadata)
}

/// Remove the file or link at `path` in `root`, if there is one
/// (best-effort).
fn remove_file_or_link(root: &AbsolutePath, path: &AbsolutePath) {
    let Some(metadata) = file_or_link_in(root, path) else {
        return;
    };
    // A directory link, which the Windows fix-up makes, is removed as a folder.
    let _ = std::fs::remove_file(path.as_path()).or_else(|err| {
        if metadata.is_symlink() { std::fs::remove_dir(path.as_path()) } else { Err(err) }
    });
}

/// Read a tar.zst output archive from `reader` to the end without writing any
/// files, which checks that it decodes, calling `on_file` with the path of
/// each file and symbolic link in it. Folders, which are stored so that
/// extracting recreates them, aren't passed.
///
/// # Errors
///
/// Returns an error if reading fails or the archive doesn't decode.
pub fn read_output_archive(reader: impl Read, mut on_file: impl FnMut(&str)) -> io::Result<()> {
    let mut archive = tar::Archive::new(zstd::Decoder::new(reader)?);
    for entry in archive.entries()? {
        let mut entry = entry?;
        if !entry.header().entry_type().is_dir() {
            on_file(&entry.path()?.to_string_lossy());
        }
        io::copy(&mut entry, &mut io::sink())?;
    }
    // Decode the rest of the stream too, so a truncated zstd frame after the
    // end of the tar data is caught.
    io::copy(&mut archive.into_inner(), &mut io::sink())?;
    Ok(())
}

/// The files and symbolic links in the output archive at `archive_path`,
/// sorted by path: see [`read_output_archive`].
///
/// # Errors
///
/// Returns an error if reading the archive fails or it doesn't decode.
pub fn list_output_files(archive_path: &AbsolutePath) -> io::Result<Vec<Str>> {
    let mut paths = Vec::new();
    read_output_archive(File::open(archive_path.as_path())?, |path| paths.push(Str::from(path)))?;
    paths.sort_unstable();
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use vt_path::AbsolutePathBuf;

    use super::*;

    #[test]
    fn listing_names_files_but_not_folders() {
        let tmp = tempfile::TempDir::new().unwrap();
        let root = AbsolutePathBuf::new(tmp.path().to_path_buf()).unwrap();
        fs::create_dir_all(root.join("dist/empty").as_path()).unwrap();
        fs::write(root.join("dist/b.js").as_path(), "b").unwrap();
        fs::write(root.join("dist/a.js").as_path(), "a").unwrap();
        let rel = |path: &str| RelativePathBuf::new(path).unwrap();
        let archive = root.join("out.tar.zst");
        create_output_archive(
            &root,
            &[rel("dist/b.js"), rel("dist/a.js")],
            &[rel("dist"), rel("dist/empty")],
            &archive,
        )
        .unwrap();

        let files = list_output_files(&archive).unwrap();
        assert_eq!(files, [Str::from("dist/a.js"), Str::from("dist/b.js")]);
    }

    #[test]
    fn check_accepts_only_complete_archives() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = AbsolutePathBuf::new(tmp.path().to_path_buf()).unwrap();
        let output = RelativePathBuf::new("output.txt").unwrap();
        std::fs::write(dir.join(&output).as_path(), "built\n".repeat(1000)).unwrap();
        let archive_path = dir.join("output.tar.zst");
        create_output_archive(&dir, &[output], &[], &archive_path).unwrap();
        let archive = std::fs::read(archive_path.as_path()).unwrap();
        read_output_archive(archive.as_slice(), |_| {}).unwrap();

        for corrupt in [&archive[..archive.len() - 1], b"corrupt"] {
            assert!(read_output_archive(corrupt, |_| {}).is_err());
        }
    }

    /// The names of the files and folders in `dir`, sorted.
    fn names(dir: &AbsolutePath) -> Vec<Str> {
        let mut names: Vec<Str> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| Str::from(entry.unwrap().file_name().to_str().unwrap()))
            .collect();
        names.sort_unstable();
        names
    }

    /// An archive that breaks off after its first files leaves the
    /// workspace as it found it: the file it created goes, the one it
    /// replaced comes back, as another task may have restored it.
    #[test]
    fn a_broken_archive_leaves_the_workspace_as_it_was() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = AbsolutePathBuf::new(tmp.path().to_path_buf()).unwrap();
        let rel = |path: &str| RelativePathBuf::new(path).unwrap();
        fs::create_dir_all(dir.join("out")).unwrap();
        fs::write(dir.join("out/first.tsbuildinfo"), "complete").unwrap();
        fs::write(dir.join("out/fresh.js"), "fresh").unwrap();
        // Noise, which zstd stores as is, so the cut falls inside this file.
        let mut state = 1_u64;
        let noise: Vec<u8> = (0..1 << 20)
            .map(|_| {
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                state.to_be_bytes()[0]
            })
            .collect();
        fs::write(dir.join("out/second.js"), noise).unwrap();
        let archive_path = dir.join("output.tar.zst");
        create_output_archive(
            &dir,
            &[rel("out/first.tsbuildinfo"), rel("out/fresh.js"), rel("out/second.js")],
            &[],
            &archive_path,
        )
        .unwrap();
        let archive = fs::read(&archive_path).unwrap();
        fs::write(&archive_path, &archive[..archive.len() / 2]).unwrap();

        let target = dir.join("target");
        fs::create_dir_all(target.join("out")).unwrap();
        fs::write(target.join("out/first.tsbuildinfo"), "stale").unwrap();
        fs::write(target.join("out/mine.txt"), "mine").unwrap();
        assert!(extract_output_archive(&target, &archive_path).is_err());
        assert_eq!(names(&target.join("out")), ["first.tsbuildinfo", "mine.txt"]);
        assert_eq!(fs::read_to_string(target.join("out/first.tsbuildinfo")).unwrap(), "stale");
        assert_eq!(fs::read_to_string(target.join("out/mine.txt")).unwrap(), "mine");
    }

    fn symlink(target: &str, link: &AbsolutePath, directory: bool) {
        #[cfg(unix)]
        {
            let _ = directory;
            std::os::unix::fs::symlink(target, link.as_path()).unwrap();
        }
        #[cfg(windows)]
        if directory {
            std::os::windows::fs::symlink_dir(target, link.as_path()).unwrap();
        } else {
            std::os::windows::fs::symlink_file(target, link.as_path()).unwrap();
        }
    }

    // Unix only: Windows doesn't resolve a relative link target with `/`
    // separators, such as `pkg/index.js`, which is how `tar` stores targets.
    #[cfg(unix)]
    #[test]
    fn symlinks_round_trip_as_links() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = AbsolutePathBuf::new(tmp.path().to_path_buf()).unwrap();
        fs::create_dir_all(dir.join("dist/pkg")).unwrap();
        fs::write(dir.join("dist/pkg/index.js"), "export default 42;").unwrap();
        let links = [
            ("file.js", "pkg/index.js", false),
            ("dependency", "pkg", true),
            ("dangling", "missing", false),
        ];
        for (name, target, directory) in links {
            symlink(target, &dir.join("dist").join(name), directory);
        }
        let files = ["dist/pkg/index.js", "dist/file.js", "dist/dependency", "dist/dangling"]
            .map(|path| RelativePathBuf::new(path).unwrap());
        let archive_path = dir.join("output.tar.zst");
        create_output_archive(&dir, &files, &[], &archive_path).unwrap();

        fs::remove_dir_all(dir.join("dist")).unwrap();
        extract_output_archive(&dir, &archive_path).unwrap();
        for (name, target, _) in links {
            let restored = fs::read_link(dir.join("dist").join(name)).unwrap();
            assert_eq!(
                RelativePathBuf::new(restored).unwrap(),
                RelativePathBuf::new(target).unwrap()
            );
        }
        assert_eq!(fs::read_to_string(dir.join("dist/file.js")).unwrap(), "export default 42;");
        assert_eq!(
            fs::read_to_string(dir.join("dist/dependency/index.js")).unwrap(),
            "export default 42;"
        );
        assert!(!dir.join("dist/dangling").as_path().exists());
    }

    #[test]
    fn restore_rejects_writing_through_a_link_outside_the_workspace() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = AbsolutePathBuf::new(tmp.path().to_path_buf()).unwrap();
        let outside = tempfile::TempDir::new().unwrap();
        let sentinel = outside.path().join("sentinel.txt");
        fs::write(&sentinel, "archived").unwrap();
        symlink(outside.path().to_str().unwrap(), &dir.join("link"), true);
        let files = ["link", "link/sentinel.txt"].map(|path| RelativePathBuf::new(path).unwrap());
        let archive_path = dir.join("output.tar.zst");
        create_output_archive(&dir, &files, &[], &archive_path).unwrap();
        fs::write(&sentinel, "must remain unchanged").unwrap();

        let restored = dir.join("restored");
        fs::create_dir_all(&restored).unwrap();
        assert!(extract_output_archive(&restored, &archive_path).is_err());
        assert_eq!(fs::read_to_string(&sentinel).unwrap(), "must remain unchanged");
    }

    /// Extracting recreates empty folders and replaces a file that is there,
    /// leaving nothing else behind.
    #[test]
    fn extracting_recreates_empty_folders() {
        let tmp = tempfile::TempDir::new().unwrap();
        let source = AbsolutePathBuf::new(tmp.path().join("source")).unwrap();
        let rel = |path: &str| RelativePathBuf::new(path).unwrap();
        std::fs::create_dir_all(source.join("out/empty").as_path()).unwrap();
        std::fs::write(source.join("out/a.txt").as_path(), "a").unwrap();
        let archive_path = AbsolutePathBuf::new(tmp.path().join("output.tar.zst")).unwrap();
        create_output_archive(&source, &[rel("out/a.txt")], &[rel("out/empty")], &archive_path)
            .unwrap();

        let target = AbsolutePathBuf::new(tmp.path().join("target")).unwrap();
        std::fs::create_dir_all(target.join("out").as_path()).unwrap();
        std::fs::write(target.join("out/a.txt").as_path(), "old").unwrap();
        extract_output_archive(&target, &archive_path).unwrap();
        assert!(target.join("out/empty").as_path().is_dir());
        assert_eq!(std::fs::read_to_string(target.join("out/a.txt").as_path()).unwrap(), "a");
        assert_eq!(names(&target.join("out")), ["a.txt", "empty"]);
    }
}
