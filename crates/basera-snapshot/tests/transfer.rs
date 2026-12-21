#![allow(clippy::unwrap_used)]
use basera_snapshot::presigned;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn an_upload_slower_than_any_one_read_still_finishes() {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    // Reads the whole request, its 1 MiB body in pieces over about 3 s, before answering.
    tokio::spawn(async move {
        let (mut s, _) = l.accept().await.unwrap();
        let mut buf = vec![0u8; 64 << 10];
        let mut got: Vec<u8> = Vec::new();
        let head = loop {
            let n = s.read(&mut buf).await.unwrap();
            assert!(n > 0, "closed before the headers ended");
            got.extend_from_slice(&buf[..n]);
            if let Some(i) = got.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
        };
        let mut body = got.len() - head;
        while body < (1 << 20) {
            tokio::time::sleep(Duration::from_millis(150)).await;
            let n = s.read(&mut buf).await.unwrap();
            assert!(n > 0, "closed after {body} bytes of the body");
            body += n;
        }
        s.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        s.shutdown().await.unwrap();
    });
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("snap.tar");
    std::fs::write(&file, vec![7u8; 1 << 20]).unwrap();
    presigned::put_file(
        &presigned::transfer_client(),
        &format!("http://{addr}/snap"),
        &file,
    )
    .await
    .unwrap();
}

#[test]
fn a_transfer_gets_longer_the_bigger_it_is() {
    assert_eq!(presigned::transfer_timeout(0), Duration::from_secs(120));
    assert_eq!(
        presigned::transfer_timeout(10 << 30),
        Duration::from_secs(120 + 10240),
        "10 GiB at 1 MiB/s"
    );
}

#[tokio::test]
async fn an_upload_the_store_stops_reading_fails_soon() {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    // Takes the connection and never reads it, so the socket's buffers fill and stay full.
    tokio::spawn(async move {
        let (s, _) = l.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        drop(s);
    });
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("snap.tar");
    std::fs::write(&file, vec![7u8; 64 << 20]).unwrap();
    let started = std::time::Instant::now();
    let r = presigned::put_file_within(
        &presigned::transfer_client(),
        &format!("http://{addr}/snap"),
        &file,
        Duration::from_secs(1),
        Duration::from_secs(5),
    )
    .await;
    assert!(r.is_err(), "{r:?}");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );
}
