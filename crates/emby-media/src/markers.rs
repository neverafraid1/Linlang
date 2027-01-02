//! Per-season audio fingerprinting and marker detection.
use crate::process::{
    SubprocessOutcome, SubprocessOutputLimits, media_command, run_cancellable_output,
};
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
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, atomic::AtomicBool},
};
use tokio::sync::watch;
const TICKS_PER_MILLISECOND: i64 = 10_000;
const MAX_MEDIA_COMMAND_OUTPUT_BYTES: usize = 1024 * 1024;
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FfmpegInputSpec {
    is_remote: bool,
    protocol_whitelist: &'static str,
    supports_rw_timeout: bool,
}

fn inspect_ffmpeg_inputs(args: &[String]) -> Result<FfmpegInputSpec, String> {
    let mut found_input = false;
    let mut saw_local = false;
    let mut remote_whitelist: Option<&'static str> = None;
    let mut all_support_rw_timeout = true;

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
            all_support_rw_timeout &= crate::command::supports_rw_timeout(input);
        } else {
            crate::strm::validate_local_media(Path::new(input), &[])
                .map_err(|error| error.to_string())?;
            saw_local = true;
            all_support_rw_timeout = false;
        }
    }

    if !found_input {
        return Err("ffmpeg invocation is missing an -i input".into());
    }
    match (saw_local, remote_whitelist) {
        (true, Some(_)) => Err("ffmpeg invocation mixes local and remote inputs".into()),
        (true, None) => Ok(FfmpegInputSpec {
            is_remote: false,
            protocol_whitelist: "file,pipe",
            supports_rw_timeout: false,
        }),
        (false, Some(protocol_whitelist)) => Ok(FfmpegInputSpec {
            is_remote: true,
            protocol_whitelist,
            supports_rw_timeout: all_support_rw_timeout,
        }),
        (false, None) => Err("ffmpeg invocation has no valid input".into()),
    }
}

#[cfg(test)]
fn ffmpeg_input_whitelist(args: &[String]) -> Result<(bool, &'static str), String> {
    inspect_ffmpeg_inputs(args).map(|spec| (spec.is_remote, spec.protocol_whitelist))
}

fn build_intro_ffmpeg_command(
    ffmpeg_path: &Path,
    args: &[String],
    spec: FfmpegInputSpec,
) -> tokio::process::Command {
    let mut command = media_command(ffmpeg_path);
    command
        .arg("-nostdin")
        .arg("-hide_banner")
        .arg("-loglevel")
        .arg("error")
        .arg("-threads")
        .arg("1")
        .arg("-filter_threads")
        .arg("1")
        .args(["-protocol_whitelist", spec.protocol_whitelist]);
    if spec.supports_rw_timeout {
        command.args(["-rw_timeout", crate::command::REMOTE_IO_TIMEOUT_MICROS]);
    } else if !spec.is_remote {
        command.args(["-format_whitelist", crate::strm::LOCAL_MEDIA_FORMATS]);
    }
    command
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

#[async_trait]
impl MediaRunner for LinlangMediaRunner {
    async fn ffmpeg(&self, args: &[String]) -> std::result::Result<CmdOutput, String> {
        let spec = inspect_ffmpeg_inputs(args)?;
        let _permits = crate::analysis::acquire(
            &self.analysis_gate,
            &self.io_semaphore,
            &self.background_cpu_budget,
            &self.remote_strm_throttle,
            spec.is_remote.then_some(self.remote_strm_interval_ms),
            Some(&self.cancel_rx),
        )
        .await?
        .ok_or("intro detection cancelled")?;
        let command = build_intro_ffmpeg_command(&self.ffmpeg_path, args, spec);
        const INTRO_FFMPEG_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);
        const INTRO_OUTPUT_LIMITS: SubprocessOutputLimits = SubprocessOutputLimits {
            max_stdout_bytes: MAX_MEDIA_COMMAND_OUTPUT_BYTES,
            max_stderr_bytes: MAX_MEDIA_COMMAND_OUTPUT_BYTES,
        };
        match run_cancellable_output(
            command,
            INTRO_FFMPEG_TIMEOUT,
            Some(&self.cancel_rx),
            INTRO_OUTPUT_LIMITS,
        )
        .await
        .map_err(|error| format!("run ffmpeg {}: {error}", self.ffmpeg_path.display()))?
        {
            SubprocessOutcome::Exited(output) => Ok(CmdOutput {
                code: output.status.code().unwrap_or(-1),
                stdout: output.stdout,
                stderr: output.stderr,
            }),
            SubprocessOutcome::TimedOut => {
                Err("ffmpeg intro decode timed out after 120s".to_string())
            }
            SubprocessOutcome::Cancelled => Err("intro detection cancelled".into()),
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
    use super::{
        build_intro_ffmpeg_command, ffmpeg_input_whitelist, fingerprint_pcm, inspect_ffmpeg_inputs,
        ms_to_ticks,
    };
    use std::path::Path;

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
    fn intro_ffmpeg_command_sets_rw_timeout_only_for_supported_protocols() {
        for (input, expect_rw_timeout, expect_format_whitelist) in [
            ("https://cdn.example.com/s01e01.mkv", true, false),
            ("rtsp://cam.example.com/stream", false, false),
            ("rtmp://ingest.example.com/live", false, false),
            ("/media/show/s01e01.mkv", false, true),
        ] {
            let raw_args = vec!["-i".into(), input.into()];
            let spec = inspect_ffmpeg_inputs(&raw_args).unwrap();
            let command = build_intro_ffmpeg_command(Path::new("ffmpeg"), &raw_args, spec);
            let argv: Vec<String> = command
                .as_std()
                .get_args()
                .map(|arg| arg.to_string_lossy().into_owned())
                .collect();
            assert_eq!(
                argv.windows(2)
                    .any(|pair| pair == ["-rw_timeout", crate::command::REMOTE_IO_TIMEOUT_MICROS]),
                expect_rw_timeout,
                "input={input} argv={argv:?}"
            );
            assert_eq!(
                argv.iter().any(|arg| arg == "-format_whitelist"),
                expect_format_whitelist,
                "input={input} argv={argv:?}"
            );
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn intro_ffmpeg_redacts_urls_in_stderr() {
        use super::LinlangMediaRunner;
        use butu_markers::MediaRunner;
        use emby_core::concurrency::{DynamicGate, RemoteStrmThrottle};
        use std::os::unix::fs::PermissionsExt;
        use std::sync::Arc;
        use tokio::sync::{Semaphore, watch};

        let dir = tempfile::tempdir().unwrap();
        let fake_ffmpeg = dir.path().join("fake-ffmpeg.sh");
        tokio::fs::write(
            &fake_ffmpeg,
            "#!/bin/sh\necho 'Error opening https://user:secret@cdn.example.com/s01e01.mkv?token=topsecret' >&2\nexit 1\n",
        )
        .await
        .unwrap();
        tokio::fs::set_permissions(&fake_ffmpeg, std::fs::Permissions::from_mode(0o755))
            .await
            .unwrap();

        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let runner = LinlangMediaRunner {
            ffmpeg_path: fake_ffmpeg,
            io_semaphore: Arc::new(Semaphore::new(1)),
            background_cpu_budget: Arc::new(Semaphore::new(1)),
            analysis_gate: Arc::new(DynamicGate::new(1)),
            remote_strm_throttle: Arc::new(RemoteStrmThrottle::new()),
            remote_strm_interval_ms: 0,
            cancel_rx,
        };
        let output = runner
            .ffmpeg(&["-i".into(), "https://cdn.example.com/s01e01.mkv".into()])
            .await
            .unwrap();
        assert_eq!(output.code, 1);
        assert!(!output.stderr.contains("secret"));
        assert!(!output.stderr.contains("topsecret"));
        assert!(
            output
                .stderr
                .contains("https://***@cdn.example.com/s01e01.mkv?***"),
            "unexpected stderr: {}",
            output.stderr
        );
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
