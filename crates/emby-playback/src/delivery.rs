//! Direct links carry a validated redirect target. HTTP conversion happens
//! only after the playback observer has synchronously registered the stream.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DirectLinkRequestType {
    Stream,
    Download,
    Test,
}

impl DirectLinkRequestType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Stream => "stream",
            Self::Download => "download",
            Self::Test => "test",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirectLinkResolution<T> {
    Disabled,
    Skipped,
    Redirect(T),
    Fallback,
    Rejected { status: u16, message: String },
}

pub trait DirectPlayObserver {
    fn mark_direct(&self, session_id: &str, local_media_path: &str);
}

pub struct DirectPlay<'a> {
    pub session_id: &'a str,
    pub local_media_path: &'a str,
    pub observer: &'a dyn DirectPlayObserver,
}

#[derive(Debug, PartialEq, Eq)]
pub enum DeliveryPlan<T> {
    Redirect(T),
    Continue,
    Rejected { status: u16, message: String },
}

impl<T> DirectLinkResolution<T> {
    pub fn into_plan(
        self,
        request_type: DirectLinkRequestType,
        local: Option<DirectPlay<'_>>,
    ) -> DeliveryPlan<T> {
        match self {
            Self::Redirect(target) => {
                if request_type == DirectLinkRequestType::Stream
                    && let Some(local) = local
                {
                    local
                        .observer
                        .mark_direct(local.session_id, local.local_media_path);
                }
                DeliveryPlan::Redirect(target)
            }
            Self::Rejected { status, message } => DeliveryPlan::Rejected { status, message },
            Self::Disabled | Self::Skipped | Self::Fallback => DeliveryPlan::Continue,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    #[derive(Default)]
    struct Recorder(Cell<usize>);

    impl DirectPlayObserver for Recorder {
        fn mark_direct(&self, id: &str, path: &str) {
            assert_eq!((id, path), ("session", "/media/file"));
            self.0.set(self.0.get() + 1);
        }
    }

    #[test]
    fn only_the_validated_local_stream_redirect_marks_once_before_return() {
        use DirectLinkRequestType::{Download, Stream, Test};
        use DirectLinkResolution::*;
        let recorder = Recorder::default();
        let local = || {
            Some(DirectPlay {
                observer: &recorder,
                session_id: "session",
                local_media_path: "/media/file",
            })
        };
        for intent in [Test, Download] {
            assert_eq!(
                Redirect(1).into_plan(intent, local()),
                DeliveryPlan::Redirect(1)
            );
        }
        assert_eq!(
            Redirect(1).into_plan(Stream, None),
            DeliveryPlan::Redirect(1)
        );
        for resolution in [Disabled, Skipped, Fallback] {
            assert_eq!(
                resolution.into_plan(Stream, local()),
                DeliveryPlan::<i32>::Continue
            );
        }
        let rejection = DirectLinkResolution::<i32>::Rejected {
            status: 502,
            message: "invalid".into(),
        };
        assert!(matches!(
            rejection.into_plan(Stream, local()),
            DeliveryPlan::Rejected { status: 502, .. }
        ));
        assert_eq!(recorder.0.get(), 0);
        assert_eq!(
            Redirect(1).into_plan(Stream, local()),
            DeliveryPlan::Redirect(1)
        );
        assert_eq!(recorder.0.get(), 1);
    }
}
