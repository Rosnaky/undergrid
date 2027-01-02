use std::{
    fs::{self, File},
    io::{Read, Write},
    path::{Component, Path},
};

use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use tar::{Archive, Builder, Header, HeaderMode};
use tokio::{io::AsyncRead, task::JoinHandle};
use tokio_util::io::SyncIoBridge;

use crate::Error;

/// Files and folders of an app as a compressed tar file. Links are followed
pub fn bundle(dir: &Path, paths: &[String]) -> Result<Vec<u8>, Error> {
    let mut tar = Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
    for path in paths {
        let path = Path::new(path);
        let mut parts = path.components();
        if !parts.all(|c| matches!(c, Component::Normal(_) | Component::CurDir)) {
            return Err(format!("'{}' is not inside the folder of the app", path.display()).into());
        }
        add(&mut tar, dir, path)?;
    }
    Ok(tar.into_inner()?.finish()?)
}

fn add(tar: &mut Builder<GzEncoder<Vec<u8>>>, dir: &Path, path: &Path) -> Result<(), Error> {
    let source = dir.join(path);
    let error = |e| format!("Failed to read '{}': {}", source.display(), e);
    let metadata = fs::metadata(&source).map_err(error)?;
    if !metadata.is_dir() && !metadata.is_file() {
        return Ok(()); // Sockets and pipes only work while their program runs
    }
    let mut header = Header::new_gnu();
    header.set_metadata_in_mode(&metadata, HeaderMode::Complete);
    if metadata.is_dir() {
        tar.append_data(&mut header, path, std::io::empty())?;
        for entry in fs::read_dir(&source).map_err(error)? {
            add(tar, dir, &path.join(entry?.file_name()))?;
        }
        return Ok(());
    }
    let data = fs::read(&source).map_err(error)?;
    if cfg!(windows) && data.starts_with(b"#!") {
        // Windows does not know which files are programs
        header.set_mode(0o755);
    }
    header.set_size(data.len() as u64);
    tar.append_data(&mut header, path, &data[..])?;
    Ok(())
}

/// A file or folder in the bundle of an app
#[derive(Clone)]
pub struct BundledFile {
    header: Header,
    pub path: String,
    pub data: Vec<u8>,
}

impl BundledFile {
    pub fn new(path: &str, data: &[u8]) -> Self {
        let mut header = Header::new_gnu();
        header.set_mode(0o600);
        Self {
            header,
            path: path.to_string(),
            data: data.to_vec(),
        }
    }

    pub fn is_dir(&self) -> bool {
        self.header.entry_type().is_dir()
    }
}

pub fn read_bundle(bundle: &[u8]) -> Result<Vec<BundledFile>, Error> {
    let mut files: Vec<BundledFile> = vec![];
    for entry in Archive::new(GzDecoder::new(bundle)).entries()? {
        let mut entry = entry?;
        let mut data = vec![];
        entry.read_to_end(&mut data)?;
        let file = BundledFile {
            header: entry.header().clone(),
            path: entry.path()?.to_string_lossy().replace('\\', "/"),
            data,
        };
        // A file is there twice if `files` has its folder as well
        match files.iter_mut().find(|f| f.path == file.path) {
            Some(old) => *old = file,
            None => files.push(file),
        }
    }
    Ok(files)
}

/// Owners and permissions stay the same
pub fn write_bundle(files: &[BundledFile]) -> Result<Vec<u8>, Error> {
    let mut tar = Builder::new(GzEncoder::new(Vec::new(), Compression::default()));
    for file in files {
        let mut header = file.header.clone();
        header.set_size(file.data.len() as u64);
        tar.append_data(&mut header, &file.path, &file.data[..])?;
    }
    Ok(tar.into_inner()?.finish()?)
}

/// Write the files of an app to a folder, and replace those with the same name
pub fn save_to(files: &[BundledFile], dir: &str) -> Result<(), Error> {
    fs::create_dir_all(dir)?;
    let bundle = write_bundle(files)?;
    Archive::new(GzDecoder::new(&bundle[..])).unpack(dir)?;
    Ok(())
}

/// Read a tar file, or a folder as one. The task fails if something could not be read
pub async fn read_as_tar(
    path: &str,
    is_file: bool,
) -> Result<
    (
        Box<dyn AsyncRead + Send + Unpin>,
        JoinHandle<std::io::Result<()>>,
    ),
    Error,
> {
    if is_file {
        let file = tokio::fs::File::open(path).await?;
        return Ok((Box::new(file), tokio::spawn(async { Ok(()) })));
    }
    let (reader, writer) = tokio::io::duplex(256 * 1024);
    let path = path.to_string();
    let task = tokio::task::spawn_blocking(move || {
        let mut tar = Builder::new(SyncIoBridge::new(writer));
        tar.follow_symlinks(false);
        // The tar program of the node cannot read files with holes
        tar.sparse(false);
        add_all(&mut tar, Path::new(&path), Path::new("."))?;
        tar.finish()
    });
    Ok((Box::new(reader), task))
}

fn add_all(tar: &mut Builder<impl Write>, source: &Path, name: &Path) -> std::io::Result<()> {
    let error =
        |e: std::io::Error| std::io::Error::new(e.kind(), format!("'{}': {}", source.display(), e));
    let metadata = fs::symlink_metadata(source).map_err(error)?;
    let kind = metadata.file_type();
    if !kind.is_dir() && !kind.is_file() && !kind.is_symlink() {
        return Ok(());
    }
    // The top folder itself can be a link
    if !kind.is_dir() && name != Path::new(".") {
        tar.append_path_with_name(source, name).map_err(error)?;
        // A file that grows damages the rest of the tar file
        let after = fs::symlink_metadata(source).map_err(error)?;
        let state = |m: &fs::Metadata| (m.len(), m.modified().ok());
        if state(&metadata) != state(&after) {
            return Err(error(std::io::Error::other("changed while it was read")));
        }
        return Ok(());
    }
    tar.append_dir(name, source).map_err(error)?;
    for entry in fs::read_dir(source).map_err(error)? {
        let file = entry.map_err(error)?.file_name();
        add_all(tar, &source.join(&file), &name.join(&file))?;
    }
    Ok(())
}

/// Can contain secrets, so other users cannot read it. The file must not exist yet
pub async fn create_private(path: &str) -> std::io::Result<tokio::fs::File> {
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    options.open(path).await
}

/// Unpack a tar file to a new folder that only this user can open
pub async fn unpack(file: &str, dir: &str) -> Result<(), Error> {
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)?;
    // Windows allows longer paths in this form
    let (file, target) = (File::open(file)?, fs::canonicalize(dir)?);
    tokio::task::spawn_blocking(move || unpack_all(file, &target))
        .await?
        .map_err(|e| format!("Not all files could be written to '{}': {}", dir, e).into())
}

/// Writes as many files as possible, for example without the links on Windows
fn unpack_all(file: File, dir: &Path) -> Result<(), Error> {
    let mut archive = Archive::new(file);
    // Names that only differ in case are the same file on Windows and macOS
    archive.set_overwrite(false);
    let mut problems = vec![];
    let mut folders = vec![];
    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = String::from_utf8_lossy(&entry.path_bytes()).into_owned();
        if cfg!(windows) && path.contains(':') {
            // It would become a hidden part of another file
            problems.push(format!("'{}': Windows does not allow ':' in names", path));
        } else if entry.header().entry_type().is_dir() {
            folders.push(entry);
        } else if let Err(e) = entry.unpack_in(dir) {
            problems.push(describe(&e));
        }
    }
    // Their permissions could prevent writing the files
    folders.sort_by(|a, b| b.path_bytes().cmp(&a.path_bytes()));
    for mut folder in folders {
        if let Err(e) = folder.unpack_in(dir) {
            problems.push(describe(&e));
        }
    }
    match problems.len() {
        0 => Ok(()),
        1 => Err(problems.remove(0).into()),
        n => Err(format!("{}, and {} more", problems[0], n - 1).into()),
    }
}

fn describe(error: &std::io::Error) -> String {
    match std::error::Error::source(error) {
        Some(reason) => format!("{}: {}", error, reason),
        None => error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn files_survive_packing() {
        let root = std::env::temp_dir().join(format!("undergrid-files-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let dir = root.join("app");
        fs::create_dir_all(dir.join("config/empty")).unwrap();
        fs::write(dir.join("config/run.sh"), "#!/bin/sh").unwrap();
        fs::write(dir.join(".env"), "A=1").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::{PermissionsExt, symlink};
            let mode = fs::Permissions::from_mode(0o755);
            fs::set_permissions(dir.join("config/run.sh"), mode).unwrap();
            symlink(dir.join(".env"), dir.join("config/link")).unwrap();
        }

        #[cfg(unix)]
        let _socket = std::os::unix::net::UnixListener::bind(dir.join("config/socket")).unwrap();
        #[cfg(unix)]
        let pipe = std::process::Command::new("mkfifo")
            .arg(dir.join("config/pipe"))
            .status();
        #[cfg(unix)]
        assert!(pipe.unwrap().success());
        let paths = ["./config", ".env", "./.env"].map(String::from);
        let bundle = bundle(&dir, &paths).unwrap();
        let mut files = read_bundle(&bundle).unwrap();
        let env = files.iter_mut().find(|f| f.path == ".env").unwrap();
        env.data = b"A=longer".to_vec();
        let bundle = write_bundle(&files).unwrap();
        let files = read_bundle(&bundle).unwrap();
        let env = files.iter().find(|f| f.path == ".env").unwrap();
        assert_eq!(env.data, b"A=longer");
        assert_eq!(files.iter().filter(|f| f.is_dir()).count(), 2);
        assert_eq!(files.iter().filter(|f| f.path == ".env").count(), 1);

        let saved = root.join("saved");
        fs::create_dir(&saved).unwrap();
        fs::write(saved.join(".env"), "A=old").unwrap();
        save_to(&files, saved.to_str().unwrap()).unwrap();
        assert_eq!(fs::read(saved.join(".env")).unwrap(), b"A=longer");
        assert!(saved.join("config/run.sh").exists());

        let mut archive = Archive::new(GzDecoder::new(&bundle[..]));
        let mut names = vec![];
        for entry in archive.entries().unwrap() {
            let entry = entry.unwrap();
            let name = entry.path().unwrap().display().to_string();
            if name.ends_with("run.sh") {
                assert_eq!(entry.header().mode().unwrap() & 0o777, 0o755);
            }
            assert!(!entry.header().entry_type().is_symlink());
            names.push(name.replace('\\', "/"));
        }
        assert!(
            names
                .iter()
                .any(|n| n.trim_end_matches('/') == "config/empty")
        );
        assert!(names.contains(&".env".to_string()));
        let is_special = |n: &String| n.contains("socket") || n.contains("pipe");
        assert!(!names.iter().any(is_special));
        assert!(super::bundle(&dir, &["../app".to_string()]).is_err());
        assert!(super::bundle(&dir, &["missing".to_string()]).is_err());

        let with_hole = File::create(dir.join("hole")).unwrap();
        with_hole.set_len(1024 * 1024).unwrap();
        let path = dir.to_str().unwrap();
        let (mut reader, task) = read_as_tar(path, false).await.unwrap();
        let mut data = Vec::new();
        reader.read_to_end(&mut data).await.unwrap();
        task.await.unwrap().unwrap();
        for entry in Archive::new(&data[..]).entries().unwrap() {
            assert!(!entry.unwrap().header().entry_type().is_gnu_sparse());
        }
        let (file, copy) = (root.join("a.tar"), root.join("copy"));
        fs::write(&file, data).unwrap();
        unpack(file.to_str().unwrap(), copy.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(fs::read(copy.join("config/run.sh")).unwrap(), b"#!/bin/sh");
        assert!(copy.join("config/empty").is_dir());
        assert!(!copy.join("config/socket").exists());
        assert!(!copy.join("config/pipe").exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert!(copy.join("config/link").is_symlink());
            let mode = fs::metadata(&copy).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o700);
        }

        let (mut reader, task) = read_as_tar("/missing", false).await.unwrap();
        let _ = reader.read_to_end(&mut Vec::new()).await;
        assert!(task.await.unwrap().is_err());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn changing_files_are_refused() {
        struct Growing<'a>(&'a Path);
        impl Write for Growing<'_> {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                fs::write(self.0, [0; 1024])?;
                Ok(data.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let root = std::env::temp_dir().join(format!("undergrid-grow-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let file = root.join("db");
        fs::write(&file, "x").unwrap();
        let mut tar = Builder::new(Growing(&file));
        let error = add_all(&mut tar, &file, Path::new("db")).unwrap_err();
        assert!(error.to_string().contains("changed"), "{}", error);
        std::mem::forget(tar);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn files_after_a_problem_are_written() {
        let root = std::env::temp_dir().join(format!("undergrid-unpack-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("copy")).unwrap();
        let mut tar = Builder::new(File::create(root.join("a.tar")).unwrap());
        for name in ["a", "a/below-a-file", "b", "b"] {
            let mut header = Header::new_gnu();
            header.set_mode(0o600);
            header.set_size(1);
            tar.append_data(&mut header, name, &b"x"[..]).unwrap();
        }
        tar.finish().unwrap();
        let file = File::open(root.join("a.tar")).unwrap();
        let error = unpack_all(file, &root.join("copy")).unwrap_err();
        assert!(error.to_string().contains("below-a-file"), "{}", error);
        assert!(error.to_string().contains("1 more"), "{}", error);
        assert!(root.join("copy/b").exists());
        fs::remove_dir_all(root).unwrap();
    }
}
