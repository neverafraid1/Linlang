use super::*;
use std::{io::ErrorKind, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::timeout,
};

type TestResult<T> = Result<T, Box<dyn std::error::Error>>;

const FONT_BYTES: usize = 1024 * 1024;

// Real demuxers, small disposable fixtures. MP4's default muxer writes moov
// after mdat. Lossless frames keep the index outside FFmpeg's initial read.
#[cfg(test)]
fn fixtures() -> std::io::Result<(Vec<u8>, Vec<u8>)> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    std::fs::File::create(dir.join("font.ttf"))?.set_len(FONT_BYTES as u64)?;
    std::fs::write(
        dir.join("caption.srt"),
        "1\n00:00:00,000 --> 00:00:00,500\nhello\n",
    )?;
    let generate = |args: &str, name: &str| {
        let output = std::process::Command::new("ffmpeg")
            .current_dir(dir)
            .args(["-loglevel", "error"])
            .args(args.split_ascii_whitespace())
            .arg(name)
            .output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        std::fs::read(dir.join(name))
    };
    Ok((
        generate(
            "-f lavfi -i color=c=black:s=64x64:r=2:d=1 -f lavfi -i anullsrc=r=8000:cl=mono:d=1 \
             -i caption.srt -c:v libx264 -c:a pcm_s16le -c:s srt -attach font.ttf \
             -metadata:s:t:0 mimetype=application/x-truetype-font -metadata:s:s:0 language=eng",
            "clip.mkv",
        )?,
        generate(
            "-f lavfi -i testsrc2=s=320x240:r=24:d=2 -c:v libx264 -qp 0",
            "tail.mp4",
        )?,
    ))
}

async fn accept_get(listener: &TcpListener, size: usize) -> TestResult<(TcpStream, usize)> {
    let (socket, _) = listener.accept().await?;
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    assert!(line.starts_with("GET "), "{line}");
    let mut start = 0;
    loop {
        line.clear();
        assert_ne!(reader.read_line(&mut line).await?, 0);
        if line == "\r\n" {
            break;
        }
        if let Some(range) = line.trim().strip_prefix("Range: bytes=") {
            start = range
                .strip_suffix('-')
                .ok_or("expected open-ended range")?
                .parse::<usize>()?;
        }
    }
    assert!(start < size);
    let mut socket = reader.into_inner();
    let headers = format!(
        "HTTP/1.1 206 Partial Content\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\
         Content-Range: bytes {start}-{}/{size}\r\nContent-Length: {}\r\n\r\n",
        size - 1,
        size - start,
    );
    socket.write_all(headers.as_bytes()).await?;
    Ok((socket, start))
}

async fn probe_file(name: &str, data: &[u8]) -> TestResult<(MediaFacts, Vec<usize>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/{name}", listener.local_addr()?);
    let probe = probe_with_permits(url, true, ());
    tokio::pin!(probe);
    let mut offsets = Vec::new();
    let facts = loop {
        tokio::select! {
            result = &mut probe => break result?,
            request = accept_get(&listener, data.len()) => {
                let (mut socket, start) = request?;
                offsets.push(start);
                // A seek can close a range before the entire body is sent.
                if let Err(error) = socket.write_all(&data[start..]).await {
                    assert!(matches!(error.kind(), ErrorKind::BrokenPipe | ErrorKind::ConnectionReset));
                }
            }
        }
    };
    eprintln!(
        "{name}: requests={}, offsets={offsets:?}, bytes_read={}/{}",
        offsets.len(),
        facts.bytes_read,
        data.len()
    );
    assert_eq!(facts.size, Some(data.len() as i64));
    assert_eq!(offsets.first(), Some(&0));
    Ok((facts, offsets))
}

#[tokio::test]
async fn remote_probe_counts_mkv_attachment_and_tail_index_reads() -> TestResult<()> {
    let Some((mkv, mp4)) =
        tokio::task::spawn_blocking(|| native_tests::ensure_ffmpeg_available().then(fixtures))
            .await?
            .transpose()?
    else {
        return Ok(());
    };
    let (facts, offsets) = probe_file("clip.mkv", &mkv).await?;
    assert_eq!(offsets, [0]);
    assert!((FONT_BYTES as i64..=mkv.len() as i64).contains(&facts.bytes_read));
    let [video, audio, sub, font] = &facts.tracks[..] else {
        panic!("unexpected MKV tracks: {:?}", facts.tracks);
    };
    assert_eq!(video.kind, TrackKind::Video);
    assert_eq!(video.codec.as_deref(), Some("h264"));
    assert_eq!(audio.kind, TrackKind::Audio);
    assert_eq!(audio.sample_rate, Some(8000));
    assert_eq!(sub.kind, TrackKind::Subtitle);
    assert_eq!(sub.language.as_deref(), Some("eng"));
    assert!(sub.is_text_subtitle_stream);
    assert_eq!(font.kind, TrackKind::Attachment);
    assert_eq!(font.index, 3);
    assert_eq!(font.display_title.as_deref(), Some("font.ttf"));

    let moov = mp4
        .windows(4)
        .rposition(|w| w == b"moov")
        .and_then(|i| i.checked_sub(4))
        .ok_or("missing MP4 index")?;
    let (facts, offsets) = probe_file("tail.mp4", &mp4).await?;
    assert!(offsets.contains(&moov), "{offsets:?}");
    assert!(offsets.len() <= 3, "{offsets:?}");
    assert!((1..mp4.len() as i64).contains(&facts.bytes_read));
    assert_eq!(facts.tracks.len(), 1);
    assert_eq!(facts.tracks[0].kind, TrackKind::Video);
    assert_eq!(facts.tracks[0].width, Some(320));
    Ok(())
}

#[tokio::test]
async fn remote_probe_reports_disconnect_and_cancels_stalled_read() -> TestResult<()> {
    for cancel in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/clip.mkv?token=private", listener.local_addr()?);
        let budget = Arc::new(Semaphore::new(1));
        let permit = budget.clone().acquire_owned().await?;
        let task = tokio::spawn(probe_with_permits(url, true, permit));
        let (mut socket, offset) =
            timeout(Duration::from_secs(5), accept_get(&listener, FONT_BYTES)).await??;
        assert_eq!(offset, 0);
        drop(listener);
        let prefix = b"\x1a\x45\xdf\xa3\xa3\x42\x86\x81";
        socket.write_all(prefix).await?;
        eprintln!("cancel={cancel}: requests=1, bytes_sent={}", prefix.len());
        if cancel {
            task.abort();
            assert!(matches!(task.await, Err(error) if error.is_cancelled()));
            // An aborted caller alone cannot release FFmpeg's permit. Wait for
            // the peer and the actual worker to exit well before the 30s deadline.
            timeout(Duration::from_secs(5), async {
                let closed = socket.read(&mut [0]).await;
                assert!(
                    matches!(closed, Ok(0))
                        || closed.is_err_and(|e| e.kind() == ErrorKind::ConnectionReset)
                );
                budget.acquire().await.map(drop)
            })
            .await
            .map_err(|_| "FFmpeg kept reading after cancellation")??;
        } else {
            drop(socket);
            let Err(error) = task.await? else {
                return Err("truncated MKV was accepted".into());
            };
            assert!(
                matches!(error, MediaError::MediaProbeError { .. }),
                "{error}"
            );
            assert!(!error.to_string().contains("private"));
        }
    }
    Ok(())
}
