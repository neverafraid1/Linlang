//! Minimal zero-dependency Protobuf wire codec and CloudDrive2 message types.
//!
//! Field tags mirror the [CD2 schema](https://www.clouddrive2.com/api/clouddrive.proto) and the official Emby
//! plugin `CloudDriveMessages.cs`. Unknown fields are skipped for forward
//! compatibility.

use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WireType {
    Varint = 0,
    Fixed64 = 1,
    LengthDelimited = 2,
    StartGroup = 3,
    EndGroup = 4,
    Fixed32 = 5,
}

impl WireType {
    fn from_u8(value: u8) -> Result<Self, ProtoError> {
        match value {
            0 => Ok(Self::Varint),
            1 => Ok(Self::Fixed64),
            2 => Ok(Self::LengthDelimited),
            3 => Ok(Self::StartGroup),
            4 => Ok(Self::EndGroup),
            5 => Ok(Self::Fixed32),
            other => Err(ProtoError::UnknownWireType(other)),
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ProtoError {
    #[error("malformed varint")]
    MalformedVarint,
    #[error("truncated protobuf message")]
    Truncated,
    #[error("invalid utf-8 string in protobuf message")]
    InvalidUtf8,
    #[error("unknown protobuf wire type: {0}")]
    UnknownWireType(u8),
    #[error("protobuf groups are not supported")]
    UnsupportedGroup,
    #[error("invalid protobuf timestamp")]
    InvalidTimestamp,
    #[error("invalid move conflict policy")]
    InvalidConflictPolicy,
}

#[derive(Debug, Default)]
pub struct ProtoWriter {
    buf: Vec<u8>,
}

impl ProtoWriter {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    /// Start a writer with a reserved 5-byte gRPC-Web frame header `[flag, 0, 0, 0, 0]`.
    pub fn new_framed(flag: u8) -> Self {
        Self {
            buf: vec![flag, 0, 0, 0, 0],
        }
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.buf
    }

    /// Backfill the 4-byte big-endian payload length into `[1..5]` and return the framed buffer.
    pub fn finish_framed(mut self) -> Vec<u8> {
        let payload_len = self.buf.len().saturating_sub(5);
        self.buf[1..5].copy_from_slice(&(payload_len as u32).to_be_bytes());
        self.buf
    }

    pub fn write_string(&mut self, field: u32, value: &str) {
        if value.is_empty() {
            return;
        }
        self.write_bytes(field, value.as_bytes());
    }

    pub fn write_bool(&mut self, field: u32, value: bool) {
        if !value {
            return;
        }
        self.write_tag(field, WireType::Varint);
        self.write_raw_varint(1);
    }

    pub fn write_varint(&mut self, field: u32, value: u64) {
        if value == 0 {
            return;
        }
        self.write_tag(field, WireType::Varint);
        self.write_raw_varint(value);
    }

    pub fn write_bytes(&mut self, field: u32, value: &[u8]) {
        if !value.is_empty() {
            self.write_present_bytes(field, value);
        }
    }

    fn write_present_bytes(&mut self, field: u32, value: &[u8]) {
        // Embedded messages and repeated elements have presence even at length zero.
        self.write_tag(field, WireType::LengthDelimited);
        self.write_raw_varint(value.len() as u64);
        self.buf.extend_from_slice(value);
    }

    fn write_tag(&mut self, field: u32, wire: WireType) {
        self.write_raw_varint(((field as u64) << 3) | (wire as u64));
    }

    fn write_raw_varint(&mut self, mut value: u64) {
        while value > 0x7f {
            self.buf.push(((value & 0x7f) as u8) | 0x80);
            value >>= 7;
        }
        self.buf.push(value as u8);
    }
}

pub struct ProtoReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ProtoReader<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub fn read_tag(&mut self) -> Result<Option<(u32, WireType)>, ProtoError> {
        if self.pos >= self.buf.len() {
            return Ok(None);
        }
        let tag = self.read_varint()?;
        let field = u32::try_from(tag >> 3).map_err(|_| ProtoError::MalformedVarint)?;
        if field == 0 {
            return Err(ProtoError::MalformedVarint);
        }
        let wire = WireType::from_u8((tag & 0x07) as u8)?;
        Ok(Some((field, wire)))
    }

    pub fn read_varint(&mut self) -> Result<u64, ProtoError> {
        let mut result: u64 = 0;
        let mut shift: u32 = 0;
        while self.pos < self.buf.len() {
            let byte = self.buf[self.pos];
            self.pos += 1;
            if shift == 63 && byte > 1 {
                return Err(ProtoError::MalformedVarint);
            }
            result |= u64::from(byte & 0x7f) << shift;
            if (byte & 0x80) == 0 {
                return Ok(result);
            }
            shift += 7;
            if shift >= 64 {
                return Err(ProtoError::MalformedVarint);
            }
        }
        Err(ProtoError::Truncated)
    }

    pub fn read_bool(&mut self) -> Result<bool, ProtoError> {
        Ok(self.read_varint()? != 0)
    }

    pub fn read_i64(&mut self) -> Result<i64, ProtoError> {
        Ok(self.read_varint()? as i64)
    }

    pub fn read_bytes(&mut self) -> Result<&'a [u8], ProtoError> {
        let len = usize::try_from(self.read_varint()?).map_err(|_| ProtoError::Truncated)?;
        let end = self.pos.checked_add(len).ok_or(ProtoError::Truncated)?;
        if end > self.buf.len() {
            return Err(ProtoError::Truncated);
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    pub fn read_string(&mut self) -> Result<String, ProtoError> {
        let bytes = self.read_bytes()?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| ProtoError::InvalidUtf8)
    }

    pub fn skip_field(&mut self, wire: WireType) -> Result<(), ProtoError> {
        match wire {
            WireType::Varint => {
                self.read_varint()?;
                Ok(())
            }
            WireType::Fixed64 => self.advance(8),
            WireType::LengthDelimited => {
                let _ = self.read_bytes()?;
                Ok(())
            }
            WireType::Fixed32 => self.advance(4),
            WireType::StartGroup | WireType::EndGroup => Err(ProtoError::UnsupportedGroup),
        }
    }

    fn advance(&mut self, count: usize) -> Result<(), ProtoError> {
        let end = self.pos.checked_add(count).ok_or(ProtoError::Truncated)?;
        if end > self.buf.len() {
            return Err(ProtoError::Truncated);
        }
        self.pos = end;
        Ok(())
    }
}

pub trait ProtoEncode {
    fn encode_to(&self, w: &mut ProtoWriter);

    fn encode(&self) -> Vec<u8> {
        let mut w = ProtoWriter::new();
        self.encode_to(&mut w);
        w.into_bytes()
    }

    /// Serialize directly after a reserved 5-byte gRPC-Web data frame header (`flag = 0x00`),
    /// avoiding a second buffer allocation and full payload copy.
    fn encode_framed(&self) -> Vec<u8> {
        let mut w = ProtoWriter::new_framed(0x00);
        self.encode_to(&mut w);
        w.finish_framed()
    }
}

pub trait ProtoDecode: Sized {
    fn decode(bytes: &[u8]) -> Result<Self, ProtoError>;
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct EmptyRequest;

impl ProtoEncode for EmptyRequest {
    fn encode_to(&self, _w: &mut ProtoWriter) {}
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct EmptyReply;

impl ProtoDecode for EmptyReply {
    fn decode(_bytes: &[u8]) -> Result<Self, ProtoError> {
        Ok(Self)
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GetTokenRequest {
    pub user_name: String,
    pub password: String,
}

impl ProtoEncode for GetTokenRequest {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.user_name);
        w.write_string(2, &self.password);
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FindFileByPathRequest {
    pub parent_path: String,
    pub path: String,
}

impl ProtoEncode for FindFileByPathRequest {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.parent_path);
        w.write_string(2, &self.path);
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ListSubFileRequest {
    pub path: String,
    pub force_refresh: bool,
}

impl ProtoEncode for ListSubFileRequest {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.path);
        w.write_bool(2, self.force_refresh);
    }
}

macro_rules! impl_proto_decode {
    ($message:ty, |$out:ident, $r:ident| { $($arms:tt)* }) => {
        impl ProtoDecode for $message {
            fn decode(bytes: &[u8]) -> Result<Self, ProtoError> {
                let mut $out = Self::default();
                let mut $r = ProtoReader::new(bytes);
                while let Some((field, wire)) = $r.read_tag()? {
                    match (field, wire) {
                        $($arms)*
                        _ => $r.skip_field(wire)?,
                    }
                }
                Ok($out)
            }
        }
    };
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CloudDriveSystemInfo {
    pub is_login: bool,
    pub user_name: String,
    pub system_ready: bool,
}

impl_proto_decode!(CloudDriveSystemInfo, |out, r| {
    (1, WireType::Varint) => out.is_login = r.read_bool()?,
    (2, WireType::LengthDelimited) => out.user_name = r.read_string()?,
    (3, WireType::Varint) => out.system_ready = r.read_bool()?,
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct JwtToken {
    pub success: bool,
    pub error_message: String,
    pub token: String,
}

impl_proto_decode!(JwtToken, |out, r| {
    (1, WireType::Varint) => out.success = r.read_bool()?,
    (2, WireType::LengthDelimited) => out.error_message = r.read_string()?,
    (3, WireType::LengthDelimited) => out.token = r.read_string()?,
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MountPoint {
    pub mount_path: String,
    pub source_dir: String,
    pub local_mount: bool,
    pub read_only: bool,
    pub is_mounted: bool,
}

impl_proto_decode!(MountPoint, |out, r| {
    (1, WireType::LengthDelimited) => out.mount_path = r.read_string()?,
    (2, WireType::LengthDelimited) => out.source_dir = r.read_string()?,
    (3, WireType::Varint) => out.local_mount = r.read_bool()?,
    (4, WireType::Varint) => out.read_only = r.read_bool()?,
    (9, WireType::Varint) => out.is_mounted = r.read_bool()?,
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GetMountPointsResult {
    pub mount_points: Vec<MountPoint>,
}

impl_proto_decode!(GetMountPointsResult, |out, r| {
    (1, WireType::LengthDelimited) => {
        let slice = r.read_bytes()?;
        out.mount_points.push(MountPoint::decode(slice)?);
    }
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CloudApi {
    pub name: String,
    pub user_name: String,
    pub nick_name: String,
}

impl_proto_decode!(CloudApi, |out, r| {
    (1, WireType::LengthDelimited) => out.name = r.read_string()?,
    (2, WireType::LengthDelimited) => out.user_name = r.read_string()?,
    (3, WireType::LengthDelimited) => out.nick_name = r.read_string()?,
});

impl ProtoEncode for CloudApi {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.name);
        w.write_string(2, &self.user_name);
        w.write_string(3, &self.nick_name);
    }
}

fn timestamp_seconds(bytes: &[u8]) -> Result<i64, ProtoError> {
    let mut r = ProtoReader::new(bytes);
    let mut seconds = 0;
    while let Some((field, wire)) = r.read_tag()? {
        match (field, wire) {
            (1, WireType::Varint) => seconds = r.read_i64()?,
            (2, WireType::Varint) => {
                if r.read_varint()? >= 1_000_000_000 {
                    return Err(ProtoError::InvalidTimestamp);
                }
            }
            (1 | 2, _) => return Err(ProtoError::InvalidTimestamp),
            _ => r.skip_field(wire)?,
        }
    }
    if !(-62_135_596_800..=253_402_300_799).contains(&seconds) {
        return Err(ProtoError::InvalidTimestamp);
    }
    Ok(seconds)
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CloudDriveFile {
    pub id: String,
    pub name: String,
    pub full_path_name: String,
    pub size: i64,
    pub write_time_unix_secs: Option<i64>,
    pub is_directory: bool,
    pub cloud_api: Option<CloudApi>,
}

impl_proto_decode!(CloudDriveFile, |out, r| {
    (1, WireType::LengthDelimited) => out.id = r.read_string()?,
    (2, WireType::LengthDelimited) => out.name = r.read_string()?,
    (3, WireType::LengthDelimited) => out.full_path_name = r.read_string()?,
    (4, WireType::Varint) => out.size = r.read_i64()?,
    (7, WireType::LengthDelimited) => out.write_time_unix_secs = Some(timestamp_seconds(r.read_bytes()?)?),
    (7, _) => return Err(ProtoError::InvalidTimestamp),
    (9, WireType::LengthDelimited) => {
        let slice = r.read_bytes()?;
        out.cloud_api = Some(CloudApi::decode(slice)?);
    }
    (30, WireType::Varint) => out.is_directory = r.read_bool()?,
});

impl ProtoEncode for CloudDriveFile {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.id);
        w.write_string(2, &self.name);
        w.write_string(3, &self.full_path_name);
        w.write_varint(4, self.size as u64);
        if let Some(seconds) = self.write_time_unix_secs {
            let mut timestamp = ProtoWriter::new();
            timestamp.write_varint(1, seconds as u64);
            w.write_present_bytes(7, &timestamp.into_bytes());
        }
        if let Some(api) = &self.cloud_api {
            w.write_present_bytes(9, &api.encode());
        }
        w.write_bool(30, self.is_directory);
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SubFilesReply {
    pub sub_files: Vec<CloudDriveFile>,
}

impl_proto_decode!(SubFilesReply, |out, r| {
    (1, WireType::LengthDelimited) => {
        let slice = r.read_bytes()?;
        out.sub_files.push(CloudDriveFile::decode(slice)?);
    }
});

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum FileSystemChangeType {
    #[default]
    Create = 0,
    Delete = 1,
    Rename = 2,
}

impl FileSystemChangeType {
    fn from_i64(value: i64) -> Self {
        match value {
            1 => Self::Delete,
            2 => Self::Rename,
            _ => Self::Create,
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FileSystemChange {
    pub change_type: FileSystemChangeType,
    pub is_directory: bool,
    pub path: String,
    pub new_path: Option<String>,
}

impl_proto_decode!(FileSystemChange, |out, r| {
    (1, WireType::Varint) => {
        out.change_type = FileSystemChangeType::from_i64(r.read_i64()?)
    }
    (2, WireType::Varint) => out.is_directory = r.read_bool()?,
    (3, WireType::LengthDelimited) => out.path = r.read_string()?,
    (4, WireType::LengthDelimited) => out.new_path = Some(r.read_string()?),
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CloudDrivePushMessage {
    pub message_type: i32,
    pub file_system_change: Option<FileSystemChange>,
}

impl CloudDrivePushMessage {
    pub const FILE_SYSTEM_CHANGE_TYPE: i32 = 4;

    pub fn is_file_system_change(&self) -> bool {
        self.message_type == Self::FILE_SYSTEM_CHANGE_TYPE && self.file_system_change.is_some()
    }
}

impl_proto_decode!(CloudDrivePushMessage, |out, r| {
    (1, WireType::Varint) => out.message_type = r.read_i64()? as i32,
    (5, WireType::LengthDelimited) => {
        let slice = r.read_bytes()?;
        out.file_system_change = Some(FileSystemChange::decode(slice)?);
    }
});

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    pub start: u64,
    pub length: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PrefetchFileRangesRequest {
    pub path: String,
    pub ranges: Vec<ByteRange>,
    pub priority: u32,
    pub ttl_seconds: u32,
    pub replace_existing: bool,
}

impl PrefetchFileRangesRequest {
    pub const PRIORITY_NORMAL: u32 = 1;
    pub const PRIORITY_HIGH: u32 = 2;
}

impl ProtoEncode for PrefetchFileRangesRequest {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.path);
        for range in &self.ranges {
            let mut nested = ProtoWriter::new();
            nested.write_varint(1, range.start);
            nested.write_varint(2, range.length);
            w.write_bytes(2, &nested.into_bytes());
        }
        w.write_varint(3, u64::from(self.priority));
        w.write_varint(5, u64::from(self.ttl_seconds));
        w.write_bool(6, self.replace_existing);
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PrefetchFileRangesReply {
    pub hint_id: u64,
    pub accepted_range_count: u32,
    pub rejected_range_count: u32,
}

impl_proto_decode!(PrefetchFileRangesReply, |out, r| {
    (1, WireType::Varint) => out.hint_id = r.read_varint()?,
    (2, WireType::Varint) => out.accepted_range_count = r.read_varint()? as u32,
    (3, WireType::Varint) => out.rejected_range_count = r.read_varint()? as u32,
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CancelFilePrefetchRequest {
    pub path: String,
}

impl ProtoEncode for CancelFilePrefetchRequest {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.path);
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FileRequest {
    pub path: String,
}

impl ProtoEncode for FileRequest {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.path);
    }
}

impl_proto_decode!(FileRequest, |out, r| {
    (1, WireType::LengthDelimited) => out.path = r.read_string()?,
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CreateFolderRequest {
    pub parent_path: String,
    pub folder_name: String,
}

impl ProtoEncode for CreateFolderRequest {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.parent_path);
        w.write_string(2, &self.folder_name);
    }
}

impl_proto_decode!(CreateFolderRequest, |out, r| {
    (1, WireType::LengthDelimited) => out.parent_path = r.read_string()?,
    (2, WireType::LengthDelimited) => out.folder_name = r.read_string()?,
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct FileOperationResult {
    pub success: bool,
    pub error_message: String,
    pub result_file_paths: Vec<String>,
}

impl ProtoEncode for FileOperationResult {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_bool(1, self.success);
        w.write_string(2, &self.error_message);
        for path in &self.result_file_paths {
            w.write_present_bytes(3, path.as_bytes());
        }
    }
}

impl_proto_decode!(FileOperationResult, |out, r| {
    (1, WireType::Varint) => out.success = r.read_bool()?,
    (2, WireType::LengthDelimited) => out.error_message = r.read_string()?,
    (3, WireType::LengthDelimited) => out.result_file_paths.push(r.read_string()?),
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CreateFolderResult {
    pub folder_created: Option<CloudDriveFile>,
    pub result: Option<FileOperationResult>,
}

impl ProtoEncode for CreateFolderResult {
    fn encode_to(&self, w: &mut ProtoWriter) {
        if let Some(file) = &self.folder_created {
            w.write_present_bytes(1, &file.encode());
        }
        if let Some(result) = &self.result {
            w.write_present_bytes(2, &result.encode());
        }
    }
}

impl_proto_decode!(CreateFolderResult, |out, r| {
    (1, WireType::LengthDelimited) => out.folder_created = Some(CloudDriveFile::decode(r.read_bytes()?)?),
    (2, WireType::LengthDelimited) => out.result = Some(FileOperationResult::decode(r.read_bytes()?)?),
});

/// Client policy. Abort requires checking the destination before and after
/// the RPC and has no representation in CloudDrive2's wire enum.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum MoveFileConflictPolicy {
    Overwrite,
    Rename,
    Skip,
    #[default]
    Abort,
}

/// Only the documented CD2 values can be encoded. When the optional field
/// is absent, default to the non-overwriting policy.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WireMoveFileConflictPolicy {
    Overwrite = 0,
    Rename = 1,
    #[default]
    Skip = 2,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct MoveFileRequest {
    pub the_file_paths: Vec<String>,
    pub dest_path: String,
    pub conflict_policy: WireMoveFileConflictPolicy,
}

impl ProtoEncode for MoveFileRequest {
    fn encode_to(&self, w: &mut ProtoWriter) {
        for path in &self.the_file_paths {
            w.write_present_bytes(1, path.as_bytes());
        }
        w.write_string(2, &self.dest_path);
        // Optional enum. Explicit Overwrite (0) must retain presence.
        w.write_tag(3, WireType::Varint);
        w.write_raw_varint(self.conflict_policy as u64);
    }
}

impl_proto_decode!(MoveFileRequest, |out, r| {
    (1, WireType::LengthDelimited) => out.the_file_paths.push(r.read_string()?),
    (2, WireType::LengthDelimited) => out.dest_path = r.read_string()?,
    (3, WireType::Varint) => out.conflict_policy = match r.read_varint()? {
        0 => WireMoveFileConflictPolicy::Overwrite,
        1 => WireMoveFileConflictPolicy::Rename,
        2 => WireMoveFileConflictPolicy::Skip,
        _ => return Err(ProtoError::InvalidConflictPolicy),
    },
    (3, _) => return Err(ProtoError::InvalidConflictPolicy),
});

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RenameFileRequest {
    pub the_file_path: String,
    pub new_name: String,
}

impl ProtoEncode for RenameFileRequest {
    fn encode_to(&self, w: &mut ProtoWriter) {
        w.write_string(1, &self.the_file_path);
        w.write_string(2, &self.new_name);
    }
}

impl_proto_decode!(RenameFileRequest, |out, r| {
    (1, WireType::LengthDelimited) => out.the_file_path = r.read_string()?,
    (2, WireType::LengthDelimited) => out.new_name = r.read_string()?,
});

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip<T: ProtoEncode + ProtoDecode + std::fmt::Debug + PartialEq>(
        value: T,
        wire: &[u8],
    ) {
        assert_eq!(value.encode(), wire);
        let framed = value.encode_framed();
        assert_eq!(framed[0], 0x00);
        assert_eq!(&framed[1..5], &(wire.len() as u32).to_be_bytes());
        assert_eq!(&framed[5..], wire);
        assert_eq!(T::decode(wire).unwrap(), value);
    }

    #[test]
    fn file_metadata_uses_timestamp_seconds_and_preserves_epoch_presence() {
        let file = CloudDriveFile {
            id: "i".into(),
            name: "a".into(),
            full_path_name: "/a".into(),
            size: 42,
            write_time_unix_secs: Some(123),
            cloud_api: Some(CloudApi {
                name: "d".into(),
                user_name: "u".into(),
                nick_name: "n".into(),
            }),
            is_directory: true,
        };
        round_trip(file, b"\x0a\x01i\x12\x01a\x1a\x02/a\x20\x2a\x3a\x02\x08\x7b\x4a\x09\x0a\x01d\x12\x01u\x1a\x01n\xf0\x01\x01");
        round_trip(
            CloudDriveFile {
                write_time_unix_secs: Some(0),
                ..Default::default()
            },
            b"\x3a\x00",
        );
        assert_eq!(
            CloudDriveFile::decode(&[]).unwrap().write_time_unix_secs,
            None
        );
        let dated =
            CloudDriveFile::decode(b"\x3a\x0d\x08\xff\xff\xff\xff\xff\xff\xff\xff\xff\x01\x10\x7b")
                .unwrap();
        assert_eq!(dated.write_time_unix_secs, Some(-1));
        assert_eq!(CloudDriveFile::decode(&dated.encode()).unwrap(), dated);
        assert!(CloudDriveFile::decode(b"\x3a\x01\x08").is_err());
        assert!(CloudDriveFile::decode(b"\x3a\x06\x10\x80\x94\xeb\xdc\x03").is_err());
    }

    #[test]
    fn write_messages_match_wire_tags_and_nested_presence() {
        round_trip(
            CreateFolderRequest {
                parent_path: "/a".into(),
                folder_name: "b".into(),
            },
            b"\x0a\x02/a\x12\x01b",
        );
        round_trip(
            CreateFolderResult {
                folder_created: Some(CloudDriveFile {
                    id: "i".into(),
                    ..Default::default()
                }),
                result: Some(FileOperationResult {
                    success: true,
                    ..Default::default()
                }),
            },
            b"\x0a\x03\x0a\x01i\x12\x02\x08\x01",
        );
        round_trip(
            CreateFolderResult {
                folder_created: None,
                result: Some(FileOperationResult::default()),
            },
            b"\x12\x00",
        );
        round_trip(
            RenameFileRequest {
                the_file_path: "/a".into(),
                new_name: "b".into(),
            },
            b"\x0a\x02/a\x12\x01b",
        );
        round_trip(FileRequest { path: "/a".into() }, b"\x0a\x02/a");
        round_trip(
            FileOperationResult {
                success: false,
                error_message: "err".into(),
                result_file_paths: vec!["/a".into(), "/b".into()],
            },
            b"\x12\x03err\x1a\x02/a\x1a\x02/b",
        );
    }

    #[test]
    fn move_round_trips_only_documented_wire_policies() -> Result<(), ProtoError> {
        use WireMoveFileConflictPolicy::*;
        assert_eq!(
            MoveFileConflictPolicy::default(),
            MoveFileConflictPolicy::Abort
        );
        assert_eq!(MoveFileRequest::default().conflict_policy, Skip);
        assert_eq!(MoveFileRequest::decode(&[])?.conflict_policy, Skip);
        for (value, policy) in [(0, Overwrite), (1, Rename), (2, Skip)] {
            let mut wire = b"\x0a\x02/a\x0a\x02/b\x12\x02/d\x18".to_vec();
            wire.push(value);
            round_trip(
                MoveFileRequest {
                    the_file_paths: vec!["/a".into(), "/b".into()],
                    dest_path: "/d".into(),
                    conflict_policy: policy,
                },
                &wire,
            );
        }
        Ok(())
    }

    #[test]
    fn move_rejects_undocumented_wire_policies_and_wrong_wire_type() {
        for bytes in [&[0x18, 3][..], &[0x18, 4], &[0x18, 0x80, 2], &[0x1a, 0]] {
            assert_eq!(
                MoveFileRequest::decode(bytes),
                Err(ProtoError::InvalidConflictPolicy)
            );
        }
    }

    #[test]
    fn system_info_decodes_known_tags_and_skips_unknown_fields() {
        let mut w = ProtoWriter::new();
        w.write_bool(1, true);
        w.write_string(2, "user@example.com");
        w.write_bool(3, true);
        // Unknown future fields: varint (99), string (100)
        w.write_varint(99, 123456);
        w.write_string(100, "extra-field");

        let info = CloudDriveSystemInfo::decode(&w.into_bytes()).unwrap();
        assert!(info.is_login);
        assert_eq!(info.user_name, "user@example.com");
        assert!(info.system_ready);
    }

    #[test]
    fn mount_points_and_cloud_drive_file_decode_all_fields() {
        let mut mp = ProtoWriter::new();
        mp.write_string(1, "/CloudNAS");
        mp.write_string(2, "/115/Movies");
        mp.write_bool(3, true);
        mp.write_bool(4, true);
        mp.write_bool(9, true);

        let mut res = ProtoWriter::new();
        res.write_bytes(1, &mp.into_bytes());
        let decoded = GetMountPointsResult::decode(&res.into_bytes()).unwrap();
        assert_eq!(decoded.mount_points.len(), 1);
        assert_eq!(decoded.mount_points[0].mount_path, "/CloudNAS");
        assert_eq!(decoded.mount_points[0].source_dir, "/115/Movies");
        assert!(decoded.mount_points[0].local_mount);
        assert!(decoded.mount_points[0].read_only);
        assert!(decoded.mount_points[0].is_mounted);

        let mut api = ProtoWriter::new();
        api.write_string(1, "115open");
        api.write_string(2, "10000001");
        api.write_string(3, "My115");

        let mut file = ProtoWriter::new();
        file.write_string(2, "Inception.mkv");
        file.write_string(3, "/115/Movies/Inception.mkv");
        file.write_varint(4, 15_000_000_000);
        file.write_bytes(9, &api.into_bytes());
        file.write_bool(30, false);

        let parsed = CloudDriveFile::decode(&file.into_bytes()).unwrap();
        assert_eq!(parsed.name, "Inception.mkv");
        assert_eq!(parsed.full_path_name, "/115/Movies/Inception.mkv");
        assert_eq!(parsed.size, 15_000_000_000);
        assert!(!parsed.is_directory);
        let cloud_api = parsed.cloud_api.unwrap();
        assert_eq!(cloud_api.name, "115open");
        assert_eq!(cloud_api.user_name, "10000001");
        assert_eq!(cloud_api.nick_name, "My115");
    }

    #[test]
    fn push_message_decodes_rename_and_ignores_other_types() {
        let mut change = ProtoWriter::new();
        change.write_varint(1, FileSystemChangeType::Rename as u64);
        change.write_bool(2, false);
        change.write_string(3, "/115/Movies/old.mkv");
        change.write_string(4, "/115/Movies/new.mkv");
        // Field 5 (theFile) skipped cleanly
        change.write_bytes(5, &[0x12, 0x03, b'f', b'o', b'o']);

        let mut msg = ProtoWriter::new();
        msg.write_varint(1, CloudDrivePushMessage::FILE_SYSTEM_CHANGE_TYPE as u64);
        msg.write_bytes(5, &change.into_bytes());

        let parsed = CloudDrivePushMessage::decode(&msg.into_bytes()).unwrap();
        assert!(parsed.is_file_system_change());
        let fs = parsed.file_system_change.unwrap();
        assert_eq!(fs.change_type, FileSystemChangeType::Rename);
        assert!(!fs.is_directory);
        assert_eq!(fs.path, "/115/Movies/old.mkv");
        assert_eq!(fs.new_path.as_deref(), Some("/115/Movies/new.mkv"));
    }

    #[test]
    fn prefetch_request_encodes_exact_field_tags_and_reply_decodes() {
        let req = PrefetchFileRangesRequest {
            path: "/115/Movies/a.mkv".into(),
            ranges: vec![
                ByteRange {
                    start: 0,
                    length: 16 * 1024 * 1024,
                },
                ByteRange {
                    start: 100_000_000,
                    length: 2 * 1024 * 1024,
                },
            ],
            priority: PrefetchFileRangesRequest::PRIORITY_HIGH,
            ttl_seconds: 300,
            replace_existing: true,
        };
        let encoded = req.encode();
        let mut reader = ProtoReader::new(&encoded);
        let mut saw_path = false;
        let mut saw_ranges = 0usize;
        let mut saw_priority = 0u64;
        let mut saw_ttl = 0u64;
        let mut saw_replace = false;

        while let Some((field, wire)) = reader.read_tag().unwrap() {
            match (field, wire) {
                (1, WireType::LengthDelimited) => {
                    assert_eq!(reader.read_string().unwrap(), "/115/Movies/a.mkv");
                    saw_path = true;
                }
                (2, WireType::LengthDelimited) => {
                    let slice = reader.read_bytes().unwrap();
                    let mut nested = ProtoReader::new(slice);
                    let mut start = 0u64;
                    let mut length = 0u64;
                    while let Some((nf, nw)) = nested.read_tag().unwrap() {
                        match (nf, nw) {
                            (1, WireType::Varint) => start = nested.read_varint().unwrap(),
                            (2, WireType::Varint) => length = nested.read_varint().unwrap(),
                            _ => nested.skip_field(nw).unwrap(),
                        }
                    }
                    if saw_ranges == 0 {
                        assert_eq!((start, length), (0, 16 * 1024 * 1024));
                    } else {
                        assert_eq!((start, length), (100_000_000, 2 * 1024 * 1024));
                    }
                    saw_ranges += 1;
                }
                (3, WireType::Varint) => saw_priority = reader.read_varint().unwrap(),
                (5, WireType::Varint) => saw_ttl = reader.read_varint().unwrap(),
                (6, WireType::Varint) => saw_replace = reader.read_bool().unwrap(),
                _ => panic!("unexpected field {field} wire {wire:?}"),
            }
        }

        assert!(saw_path);
        assert_eq!(saw_ranges, 2);
        assert_eq!(saw_priority, 2);
        assert_eq!(saw_ttl, 300);
        assert!(saw_replace);

        let mut reply_w = ProtoWriter::new();
        reply_w.write_varint(1, 42);
        reply_w.write_varint(2, 2);
        reply_w.write_varint(3, 0);
        let reply = PrefetchFileRangesReply::decode(&reply_w.into_bytes()).unwrap();
        assert_eq!(reply.hint_id, 42);
        assert_eq!(reply.accepted_range_count, 2);
        assert_eq!(reply.rejected_range_count, 0);
    }

    #[test]
    fn reader_rejects_truncated_and_malformed_varint() {
        let truncated = [0x0a, 0x05, b'a', b'b']; // field 1 string len 5, only 2 bytes
        assert_eq!(
            CloudDriveSystemInfo::decode(&truncated),
            Err(ProtoError::Truncated)
        );

        let malformed = [0x80; 11];
        assert_eq!(
            CloudDriveSystemInfo::decode(&malformed),
            Err(ProtoError::MalformedVarint)
        );
    }
}
