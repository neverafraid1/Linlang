//! Adapter between playback decisions and the CloudDrive prefetch service.
pub mod admin;
use emby_clouddrive::CloudDriveService;
use emby_playback::delivery::DirectPlayObserver;

pub struct CloudDriveObserver<'a>(pub &'a CloudDriveService);

impl DirectPlayObserver for CloudDriveObserver<'_> {
    fn mark_direct(&self, session_id: &str, local_media_path: &str) {
        self.0.spawn_mark_direct(session_id, local_media_path, true);
    }
}

/// Direct markers and playback reports must use the same resolved STRM path.
pub fn local_media_path(path: &str) -> Option<&str> {
    (!path.trim().is_empty() && !emby_media::strm::is_remote_target(path)).then_some(path)
}

#[test]
fn clouddrive_excludes_remote_targets_and_preserves_local_paths() {
    for remote in [
        "ftp://example.com/a.mkv",
        "mms://example.com/a.mkv",
        "s3://bucket/a.mkv",
        "http://example.com/a.mkv",
        "https://example.com/a.mkv",
        "rtmp://example.com/a.mkv",
        "rtsp://example.com/a.mkv",
    ] {
        assert_eq!(local_media_path(remote), None, "{remote}");
    }
    for local in [
        "/CloudNAS/movie.mkv",
        r"C:\media\movie.mkv",
        r"\\nas\share\movie.mkv",
    ] {
        assert_eq!(local_media_path(local), Some(local));
    }
}
