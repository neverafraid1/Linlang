/// The same instant on the absolute WebVTT timeline and the 33-bit TS clock.
/// FFmpeg input seeks and WebVTT cue times both have millisecond precision here.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct HlsClock {
    pub local_ms: u64,
    pub mpegts: i64,
}

impl HlsClock {
    const PTS_PER_SECOND: i64 = 90_000;
    const PTS_WRAP: i64 = 1 << 33;

    pub fn new(start_time_secs: Option<f64>, timestamp_map: Option<i64>) -> Self {
        let local_ms = start_time_secs
            .filter(|start| start.is_finite() && *start > 0.0)
            .map(|start| (start * 1_000.0).round() as u64)
            .unwrap_or_default();
        let mpegts = timestamp_map
            .filter(|pts| (0..Self::PTS_WRAP).contains(pts))
            .unwrap_or_else(|| {
                let pts = i128::from(local_ms) * i128::from(Self::PTS_PER_SECOND / 1_000);
                (pts % i128::from(Self::PTS_WRAP)) as i64
            });
        Self { local_ms, mpegts }
    }

    pub fn start_time_secs(self) -> Option<f64> {
        (self.local_ms > 0).then_some(self.local_ms as f64 / 1_000.0)
    }

    pub fn output_offset(self) -> String {
        format!("{:.6}", self.mpegts as f64 / Self::PTS_PER_SECOND as f64)
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SubtitleWindow {
    pub start_ticks: Option<i64>,
    pub end_ticks: Option<i64>,
    pub copy_timestamps: bool,
    pub vtt_time_map_mpegts: Option<u64>,
}
