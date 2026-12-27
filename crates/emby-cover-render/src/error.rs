use thiserror::Error;

#[derive(Debug, Error)]
pub enum CoverRenderError {
    #[error("Failed to allocate cover canvas ({width}x{height})")]
    CanvasAllocation { width: u32, height: u32 },
    #[error("Failed to encode rendered cover image: {0}")]
    ImageEncode(String),
}
