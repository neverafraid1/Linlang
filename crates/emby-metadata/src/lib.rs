pub mod error;
pub use error::{MetadataError, ProviderResult};

pub mod bangumi;
pub mod fanart;
pub mod images;
pub mod merge;
pub mod posterizarr;
pub mod provider;
pub mod tmdb;
pub mod tvdb;

pub use images::{IntoImageBytes, detect_raster_image_signature, has_raster_image_signature};
pub use provider::{
    DisallowedOutboundAddressError, MAX_ARTWORK_REDIRECTS, OutboundHttpError, OutboundPolicy,
    ValidatingDnsResolver, configure_outbound_client_builder, filter_resolved_outbound_addrs,
    find_disallowed_outbound_address_error, read_bounded_bytes, read_outbound_bytes,
    resolve_and_validate_outbound_host, send_readonly_outbound_request, validate_outbound_hostname,
    validate_outbound_url,
};
