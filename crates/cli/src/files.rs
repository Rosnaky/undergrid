use std::{
    fs::{self, File},
    path::{Component, Path},
};

use flate2::{Compression, write::GzEncoder};
use tar::{Builder, Header, HeaderMode};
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
        tar.append_dir_all(".", path)?;
        tar.finish()
    });
    Ok((Box::new(reader), task))
}

/// Can contain secrets, so other users cannot read it
pub async fn create_private(path: &str) -> std::io::Result<tokio::fs::File> {
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    options.mode(0o600);
    options.open(path).await
}

/// Unpack a tar file to a new folder
pub async fn unpack(file: &str, dir: &str) -> Result<(), Error> {
    fs::create_dir(dir)?;
    let (file, target) = (File::open(file)?, dir.to_string());
    tokio::task::spawn_blocking(move || tar::Archive::new(file).unpack(target))
        .await?
        .map_err(|e| format!("Not all files could be written to '{}': {}", dir, e).into())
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

        let paths = ["./config", ".env"].map(String::from);
        let bundle = bundle(&dir, &paths).unwrap();
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(&bundle[..]));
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
        assert!(super::bundle(&dir, &["../app".to_string()]).is_err());
        assert!(super::bundle(&dir, &["missing".to_string()]).is_err());

        let path = dir.to_str().unwrap();
        let (mut reader, task) = read_as_tar(path, false).await.unwrap();
        let mut data = Vec::new();
        reader.read_to_end(&mut data).await.unwrap();
        task.await.unwrap().unwrap();
        let (file, copy) = (root.join("a.tar"), root.join("copy"));
        fs::write(&file, data).unwrap();
        unpack(file.to_str().unwrap(), copy.to_str().unwrap())
            .await
            .unwrap();
        assert_eq!(fs::read(copy.join("config/run.sh")).unwrap(), b"#!/bin/sh");
        assert!(copy.join("config/empty").is_dir());

        let (mut reader, task) = read_as_tar("/missing", false).await.unwrap();
        let _ = reader.read_to_end(&mut Vec::new()).await;
        assert!(task.await.unwrap().is_err());
        fs::remove_dir_all(root).unwrap();
    }
}
