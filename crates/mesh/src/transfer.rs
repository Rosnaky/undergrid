use std::time::Duration;

pub use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::mpsc::Sender,
};
use tokio_stream::{Stream, StreamExt};
use tonic::Status;

use crate::undergrid::{VolumeData, volume_data::Part};

const CHUNK_BYTES: usize = 256 * 1024;

/// An app is stopped during a transfer, so do not wait forever
const TIMEOUT: Duration = Duration::from_secs(120);

pub fn sha256(data: &[u8]) -> Vec<u8> {
    Sha256::digest(data).to_vec()
}

pub async fn send_part<T>(
    part: Part,
    tx: &Sender<T>,
    wrap: fn(VolumeData) -> T,
) -> Result<(), String> {
    let message = wrap(VolumeData { part: Some(part) });
    match tokio::time::timeout(TIMEOUT, tx.send(message)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(_)) => Err("The other side stopped the transfer".to_string()),
        Err(_) => Err("The other side stopped reading".to_string()),
    }
}

/// Send everything and return the hash, which completes the transfer once it is sent
pub async fn send<T>(
    mut reader: impl AsyncRead + Unpin,
    tx: &Sender<T>,
    wrap: fn(VolumeData) -> T,
) -> Result<Vec<u8>, String> {
    let mut hash = Sha256::new();
    let mut buffer = vec![0; CHUNK_BYTES];
    loop {
        let n = reader.read(&mut buffer).await.map_err(|e| e.to_string())?;
        if n == 0 {
            return Ok(hash.finalize().to_vec());
        }
        hash.update(&buffer[..n]);
        send_part(Part::Data(buffer[..n].to_vec()), tx, wrap).await?;
    }
}

pub async fn next_part(
    stream: &mut (impl Stream<Item = Result<VolumeData, Status>> + Unpin),
) -> Result<Part, String> {
    tokio::time::timeout(TIMEOUT, stream.next())
        .await
        .map_err(|_| "The other side stopped sending".to_string())?
        .transpose()
        .map_err(|e| e.message().to_string())?
        .and_then(|message| message.part)
        .ok_or_else(|| "The transfer is incomplete".to_string())
}

/// Write one tar file and check its hash
pub async fn receive(
    stream: &mut (impl Stream<Item = Result<VolumeData, Status>> + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
) -> Result<(), String> {
    let mut hash = Sha256::new();
    loop {
        match next_part(stream).await? {
            Part::Data(data) => {
                hash.update(&data);
                writer
                    .write_all(&data)
                    .await
                    .map_err(|e| format!("Could not write the data: {}", e))?;
            }
            Part::Sha256(expected) => {
                writer.flush().await.map_err(|e| e.to_string())?;
                if hash.finalize().to_vec() != expected {
                    return Err("The data changed on the way".to_string());
                }
                return Ok(());
            }
            _ => return Err("Unexpected message".to_string()),
        }
    }
}
