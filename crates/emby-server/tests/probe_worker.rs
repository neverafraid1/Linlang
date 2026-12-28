#![cfg(feature = "native-probe")]

use emby_media::probe::ProbeResult;
use tokio::process::Command;

#[tokio::test]
async fn probe_worker_reads_local_audio_without_server_configuration() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("local audio.wav");
    let probe = async || -> anyhow::Result<serde_json::Value> {
        let output = Command::new(env!("CARGO_BIN_EXE_linlang-server"))
            .env_remove("DATABASE_URL")
            .env_remove("TEST_DATABASE_URL")
            .env("TOKIO_WORKER_THREADS", "1")
            .arg("--probe-local")
            .arg(&path)
            .output()
            .await?;
        assert!(output.status.success(), "{:?}", output.stderr);
        Ok(serde_json::from_slice(&output.stdout)?)
    };
    assert_eq!(probe().await?, "Missing");
    // 100 ms of 8 kHz mono PCM, 16 bits per sample.
    let mut wav = b"RIFF".to_vec();
    wav.extend(1636_u32.to_le_bytes());
    wav.extend(b"WAVEfmt \x10\0\0\0\x01\0\x01\0");
    wav.extend(8000_u32.to_le_bytes());
    wav.extend(16000_u32.to_le_bytes());
    wav.extend(b"\x02\0\x10\0data");
    wav.extend(1600_u32.to_le_bytes());
    wav.resize(1644, 0);
    tokio::fs::write(&path, wav).await?;
    let result = ProbeResult {
        source_info: serde_json::from_value(probe().await?["Probed"].take())?,
    };
    assert_eq!(result.source_info.media_streams.len(), 1);
    assert_eq!(
        result.source_info.media_streams[0].codec.as_deref(),
        Some("pcm_s16le")
    );
    Ok(())
}
