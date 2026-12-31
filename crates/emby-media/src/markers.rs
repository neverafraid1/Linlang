//! Per-season audio fingerprinting and marker detection.
use crate::process::media_command;
use async_trait::async_trait;
use butu_markers::{
    CmdOutput, EpisodeInput, MarkerType as DetectedMarkerType, MediaKind, MediaRunner, NullSink,
    SeasonInput, ShowInput, analyze_fast,
};
use emby_core::concurrency::{DynamicGate, RemoteStrmThrottle, until_cancelled};
use rusty_chromaprint::{Configuration, Fingerprinter};
use serde_json::json;
use std::{
    collections::BTreeMap,
    io::Read,
    path::PathBuf,
    process::Stdio,
    sync::{Arc, atomic::AtomicBool},
};
use tokio::io::AsyncReadExt;
use tokio::sync::watch;
const TICKS_PER_MILLISECOND: i64 = 10_000;
const MAX_MEDIA_COMMAND_OUTPUT_BYTES: u64 = 1024 * 1024;
const MAX_FINGERPRINT_PCM_BYTES: usize = 64 * 1024 * 1024;

#[derive(Default)]
pub struct SeasonGroups(BTreeMap<i32, Vec<(EpisodeInput, bool)>>);
pub struct Markers {
    pub item_id: i64,
    pub intro: Option<(i64, i64)>,
    pub credits: Option<i64>,
}
impl SeasonGroups {
    pub fn add(
        &mut self,
        id: i64,
        stream_url: String,
        ticks: i64,
        season: i32,
        episode: i32,
        has_markers: bool,
    ) {
        let Some(duration_ms) = u64::try_from(ticks / TICKS_PER_MILLISECOND)
            .ok()
            .filter(|v| *v > 0)
        else {
            return;
        };
        self.0.entry(season).or_default().push((
            EpisodeInput {
                id: id.to_string(),
                stream_url,
                duration_ms,
                season,
                episode,
                headers: None,
            },
            has_markers,
        ));
    }
    pub async fn detect(
        self,
        title: String,
        external_ids: Vec<String>,
        runner: Arc<LinlangMediaRunner>,
        cancelled: Arc<AtomicBool>,
        fingerprint_concurrency: usize,
    ) -> Result<Vec<Markers>, String> {
        let seasons = self.0;
        // Skip seasons with fewer than 2 episodes (cross-episode audio matching
        // requires at least 2) or where every eligible episode already has
        // detected markers, avoiding redundant FFmpeg re-decoding on every sweep.
        let pending_seasons: Vec<SeasonInput> = seasons
            .into_iter()
            .filter(|(_, eps)| eps.len() >= 2 && eps.iter().any(|(_, has)| !*has))
            .map(|(season_number, eps)| SeasonInput {
                season_number,
                episodes: eps.into_iter().map(|(ep, _)| ep).collect(),
            })
            .collect();
        if pending_seasons.is_empty() {
            return Ok(Vec::new());
        }

        let show = ShowInput {
            title,
            external_ids,
            kind: MediaKind::Tv,
            seasons: pending_seasons,
        };
        let results = analyze_fast(
            runner,
            Arc::new(NullSink),
            vec![show],
            cancelled,
            fingerprint_concurrency,
        )
        .await
        .map_err(|e| e.to_string())?;
        let mut updates = Vec::new();
        for result in results {
            let item_id = result
                .episode_id
                .parse::<i64>()
                .map_err(|e| format!("Invalid episode ID: {e}"))?;
            let markers = &result.markers;
            let intro = markers
                .iter()
                .find(|marker| marker.marker_type == DetectedMarkerType::Intro)
                .map(|marker| (ms_to_ticks(marker.start_ms), ms_to_ticks(marker.end_ms)))
                .filter(|(start, end)| end > start);
            let credits = markers
                .iter()
                .find(|marker| marker.marker_type == DetectedMarkerType::Credits)
                .map(|marker| ms_to_ticks(marker.start_ms));
            if intro.is_none() && credits.is_none() {
                continue;
            }
            updates.push(Markers {
                item_id,
                intro,
                credits,
            });
        }
        Ok(updates)
    }
}
fn ms_to_ticks(ms: u64) -> i64 {
    ms.saturating_mul(TICKS_PER_MILLISECOND as u64)
        .min(i64::MAX as u64) as i64
}

pub struct LinlangMediaRunner {
    pub ffmpeg_path: PathBuf,
    pub io_semaphore: Arc<tokio::sync::Semaphore>,
    pub background_cpu_budget: Arc<tokio::sync::Semaphore>,
    pub analysis_gate: Arc<DynamicGate>,
    pub remote_strm_throttle: Arc<RemoteStrmThrottle>,
    pub remote_strm_interval_ms: u64,
    pub cancel_rx: watch::Receiver<bool>,
}

fn ffmpeg_input_whitelist(args: &[String]) -> Result<(bool, &'static str), String> {
    let mut found_input = false;
    let mut saw_local = false;
    let mut remote_whitelist: Option<&'static str> = None;

    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg != "-i" {
            continue;
        }
        let Some(input) = iter.next() else {
            return Err("ffmpeg -i argument is missing an input target".into());
        };
        found_input = true;
        if crate::strm::is_remote_target(input) {
            let protocol = crate::strm::validate_remote_media_input(input)?;
            let whitelist = crate::strm::remote_protocol_whitelist(protocol);
            if let Some(prev) = remote_whitelist
                && prev != whitelist
            {
                return Err("ffmpeg invocation mixes incompatible remote protocols".into());
            }
            remote_whitelist = Some(whitelist);
        } else {
            crate::strm::validate_local_media(std::path::Path::new(input), &[])
                .map_err(|error| error.to_string())?;
            saw_local = true;
        }
    }

    if !found_input {
        return Err("ffmpeg invocation is missing an -i input".into());
    }
    match (saw_local, remote_whitelist) {
        (true, Some(_)) => Err("ffmpeg invocation mixes local and remote inputs".into()),
        (true, None) => Ok((false, "file,pipe")),
        (false, Some(whitelist)) => Ok((true, whitelist)),
        (false, None) => Err("ffmpeg invocation has no valid input".into()),
    }
}

#[async_trait]
impl MediaRunner for LinlangMediaRunner {
    async fn ffmpeg(&self, args: &[String]) -> std::result::Result<CmdOutput, String> {
        let mut cancel_rx = self.cancel_rx.clone();
        let (is_remote, protocol_whitelist) = ffmpeg_input_whitelist(args)?;
        let _permits = crate::analysis::acquire(
            &self.analysis_gate,
            &self.io_semaphore,
            &self.background_cpu_budget,
            &self.remote_strm_throttle,
            is_remote.then_some(self.remote_strm_interval_ms),
            Some(&cancel_rx),
        )
        .await?
        .ok_or("intro detection cancelled")?;
        let mut command = media_command(&self.ffmpeg_path);
        command
            .arg("-nostdin")
            .arg("-hide_banner")
            .arg("-loglevel")
            .arg("error")
            .arg("-threads")
            .arg("1")
            .arg("-filter_threads")
            .arg("1")
            .args(["-protocol_whitelist", protocol_whitelist]);
        if is_remote {
            command.args(["-rw_timeout", "30000000"]);
        } else {
            command.args(["-format_whitelist", crate::strm::LOCAL_MEDIA_FORMATS]);
        }
        command
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let mut child = command
            .spawn()
            .map_err(|error| format!("spawn ffmpeg {}: {error}", self.ffmpeg_path.display()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "capture ffmpeg stdout failed".to_string())?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| "capture ffmpeg stderr failed".to_string())?;
        let run = async {
            tokio::join!(
                read_command_pipe(stdout),
                read_command_pipe(stderr),
                child.wait()
            )
        };
        const INTRO_FFMPEG_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
        tokio::select! {
            timed = tokio::time::timeout(INTRO_FFMPEG_TIMEOUT, run) => {
                let (stdout, stderr, status) = timed.map_err(|_| {
                    "ffmpeg intro decode timed out after 120s".to_string()
                })?;
                let stdout = stdout?;
                let stderr = stderr?;
                Ok(CmdOutput {
                    code: status
                        .map_err(|error| format!("wait for ffmpeg failed: {error}"))?
                        .code()
                        .unwrap_or(-1),
                    stdout,
                    stderr: String::from_utf8_lossy(&stderr).into_owned(),
                })
            }
            _ = cancel_rx.wait_for(|is_cancelled| *is_cancelled) => {
                // Dropping `run` drops `child` which has `kill_on_drop(true)`
                // and immediately terminates the in-flight FFmpeg decode.
                Err("intro detection cancelled".into())
            }
        }
    }

    async fn fpcalc(&self, args: &[String]) -> std::result::Result<CmdOutput, String> {
        if *self.cancel_rx.borrow() {
            return Err("intro detection cancelled".into());
        }
        let _analysis_permit = self.analysis_gate.acquire().await;
        let Some(cpu_permit) = until_cancelled(
            Some(&self.cancel_rx),
            Arc::clone(&self.background_cpu_budget).acquire_owned(),
        )
        .await
        else {
            return Err("intro detection cancelled".into());
        };
        let cpu_permit = cpu_permit.map_err(|_| "background CPU budget closed".to_string())?;
        if *self.cancel_rx.borrow() {
            return Err("intro detection cancelled".into());
        }
        let args = args.to_vec();
        tokio::task::spawn_blocking(move || {
            let result = fingerprint_pcm(&args);
            drop(cpu_permit);
            result
        })
        .await
        .map_err(|error| format!("fingerprint worker panicked: {error}"))?
    }
}

async fn read_command_pipe<R>(pipe: R) -> std::result::Result<Vec<u8>, String>
where
    R: tokio::io::AsyncRead + Unpin,
{
    tokio::pin!(pipe);
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let read = pipe
            .read(&mut chunk)
            .await
            .map_err(|error| format!("read ffmpeg diagnostics failed: {error}"))?;
        if read == 0 {
            break;
        }
        let remaining = MAX_MEDIA_COMMAND_OUTPUT_BYTES.saturating_sub(bytes.len() as u64) as usize;
        bytes.extend_from_slice(&chunk[..read.min(remaining)]);
    }
    Ok(bytes)
}

fn fingerprint_pcm(args: &[String]) -> std::result::Result<CmdOutput, String> {
    let rate = required_arg(args, "-rate")?
        .parse::<u32>()
        .map_err(|error| error.to_string())?;
    let channels = required_arg(args, "-channels")?
        .parse::<u32>()
        .map_err(|error| error.to_string())?;
    let length = required_arg(args, "-length")?
        .parse::<usize>()
        .map_err(|error| error.to_string())?;
    let path = args
        .last()
        .ok_or_else(|| "fpcalc input path is missing".to_string())?;
    let limit = length
        .saturating_mul(rate as usize)
        .saturating_mul(channels as usize);
    let byte_limit = limit.saturating_mul(std::mem::size_of::<i16>());
    if byte_limit > MAX_FINGERPRINT_PCM_BYTES {
        return Err("decoded PCM exceeds the fingerprint memory limit".into());
    }
    let mut raw = Vec::with_capacity(byte_limit.min(8 * 1024 * 1024));
    // runtime-guard: allow-blocking(spawn_blocking-pcm-fingerprint)
    std::fs::File::open(path)
        .map_err(|error| format!("open PCM {path}: {error}"))?
        .take(byte_limit.saturating_add(1) as u64)
        .read_to_end(&mut raw)
        .map_err(|error| format!("read PCM {path}: {error}"))?;
    if raw.len() > byte_limit {
        return Err("decoded PCM exceeds the requested fingerprint window".into());
    }
    let samples: Vec<i16> = raw
        .as_chunks::<2>()
        .0
        .iter()
        .take(limit)
        .map(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]))
        .collect();
    if samples.is_empty() {
        return Err("decoded PCM is empty".into());
    }
    let duration = samples.len() as f64 / (rate as f64 * channels as f64);
    let mut fingerprinter = Fingerprinter::new(&Configuration::preset_test2());
    fingerprinter
        .start(rate, channels)
        .map_err(|error| format!("start chromaprint: {error:?}"))?;
    fingerprinter.consume(&samples);
    fingerprinter.finish();
    let fingerprint = fingerprinter.fingerprint();
    if fingerprint.is_empty() {
        return Err("chromaprint returned an empty fingerprint".into());
    }
    Ok(CmdOutput {
        code: 0,
        stdout: serde_json::to_vec(&json!({ "duration": duration, "fingerprint": fingerprint }))
            .map_err(|error| error.to_string())?,
        stderr: String::new(),
    })
}

fn required_arg<'a>(args: &'a [String], flag: &str) -> std::result::Result<&'a str, String> {
    args.iter()
        .position(|arg| arg == flag)
        .and_then(|index| args.get(index + 1))
        .map(String::as_str)
        .ok_or_else(|| format!("fpcalc argument {flag} is missing"))
}

#[cfg(test)]
mod tests {
    use super::{ffmpeg_input_whitelist, fingerprint_pcm, ms_to_ticks};

    #[test]
    fn marker_ticks_use_emby_timebase() {
        assert_eq!(ms_to_ticks(12_345), 123_450_000);
    }

    #[test]
    fn ffmpeg_input_whitelist_enforces_safe_protocols() {
        assert_eq!(
            ffmpeg_input_whitelist(&["-i".into(), "/media/show/s01e01.mkv".into()]),
            Ok((false, "file,pipe"))
        );
        assert_eq!(
            ffmpeg_input_whitelist(&[
                "-ss".into(),
                "0".into(),
                "-i".into(),
                "https://cdn.example.com/s01e01.mkv".into(),
            ]),
            Ok((true, "http,https,tcp,tls,crypto"))
        );
        for blocked in [
            "file:///etc/passwd",
            "subfile://etc/passwd",
            "concat:///etc/passwd",
            "http://169.254.169.254/latest/meta-data/",
            "https://user:pass@cdn.example.com/s01e01.mkv",
        ] {
            assert!(
                ffmpeg_input_whitelist(&["-i".into(), blocked.into()]).is_err(),
                "expected blocked input to fail: {blocked}"
            );
        }
    }

    #[test]
    fn pure_rust_fingerprint_produces_fpcalc_shape() {
        let path =
            std::env::temp_dir().join(format!("linlang-fingerprint-{}.pcm", uuid::Uuid::new_v4()));
        // Chromaprint intentionally emits no hashes for sub-frame audio. Use a
        // realistic detection window rather than a one-second synthetic clip.
        let samples = (0..(22_050usize * 20))
            .flat_map(|i| {
                (((i as f32 * 0.2).sin() * i16::MAX as f32 * 0.4).round() as i16).to_le_bytes()
            })
            .collect::<Vec<_>>();
        std::fs::write(&path, samples).unwrap();
        let args = vec![
            "-raw".into(),
            "-json".into(),
            "-length".into(),
            "20".into(),
            "-rate".into(),
            "22050".into(),
            "-channels".into(),
            "1".into(),
            "-format".into(),
            "s16le".into(),
            path.to_string_lossy().into_owned(),
        ];
        let output = fingerprint_pcm(&args).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(
            value["fingerprint"]
                .as_array()
                .is_some_and(|values| !values.is_empty())
        );
        let _ = std::fs::remove_file(path);
    }
}
