pub mod channel;
mod ipc_path;
use std::iter;

use bumpalo::Bump;
pub use ipc_path::IpcPath;
pub use vt_ipc_str::IpcStr;
use wincode::{SchemaRead, SchemaWrite};

/// The kind of a single-path access, for building a record before its path
/// is resolved.
///
/// The clients choose it from an intercepted call's arguments, resolve the
/// path, then build the record with [`AccessMode::with_path`]. It is never
/// sent: [`PathAccess`] is the record, and accesses that touch more than one
/// path build it directly.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum AccessMode {
    Read,
    Write,
    ReadWrite,
    ReadDir,
    RenameTarget,
    Mkdir,
}

impl AccessMode {
    #[must_use]
    pub const fn with_path(self, path: &IpcPath) -> PathAccess<'_> {
        match self {
            Self::Read => PathAccess::Read(path),
            Self::Write => PathAccess::Write(path),
            Self::ReadWrite => PathAccess::ReadWrite(path),
            Self::ReadDir => PathAccess::ReadDir(path),
            Self::RenameTarget => PathAccess::RenameTarget(path),
            Self::Mkdir => PathAccess::Mkdir(path),
        }
    }
}

/// A file system access made by a traced process, with the paths it touched.
// TODO: add follow_symlinks (O_NOFOLLOW)
#[derive(SchemaWrite, SchemaRead, Debug, Clone, Copy, PartialEq, Eq)]
#[wincode(tag_encoding = "u8")]
pub enum PathAccess<'a> {
    Read(&'a IpcPath),
    Write(&'a IpcPath),
    ReadWrite(&'a IpcPath),
    ReadDir(&'a IpcPath),
    /// The new path of a rename. What is there after the call, a file or a
    /// whole folder, was put there without being opened.
    RenameTarget(&'a IpcPath),
    /// A folder made by `mkdir`, recorded whether or not the call succeeded,
    /// so the folder may have been there already.
    Mkdir(&'a IpcPath),
}

impl<'a> PathAccess<'a> {
    /// The paths this access touched.
    pub fn paths(self) -> impl Iterator<Item = &'a IpcPath> {
        match self {
            PathAccess::Read(path)
            | PathAccess::Write(path)
            | PathAccess::ReadWrite(path)
            | PathAccess::ReadDir(path)
            | PathAccess::RenameTarget(path)
            | PathAccess::Mkdir(path) => iter::once(path),
        }
    }

    #[must_use]
    pub fn clone_in<'bump>(&self, bump: &'bump Bump) -> PathAccess<'bump> {
        match self {
            PathAccess::Read(path) => PathAccess::Read(path.clone_in(bump)),
            PathAccess::Write(path) => PathAccess::Write(path.clone_in(bump)),
            PathAccess::ReadWrite(path) => PathAccess::ReadWrite(path.clone_in(bump)),
            PathAccess::ReadDir(path) => PathAccess::ReadDir(path.clone_in(bump)),
            PathAccess::RenameTarget(path) => PathAccess::RenameTarget(path.clone_in(bump)),
            PathAccess::Mkdir(path) => PathAccess::Mkdir(path.clone_in(bump)),
        }
    }
}

/// What a traced process reports through the channel on Windows.
///
/// A file access with the id of the process that made it, or the start of a
/// child process. The process ids let a runner tell which process tree
/// touched a path, for example to split one test run into per-file cache
/// entries.
///
/// Unix senders still send bare [`PathAccess`] frames; the receiver gives
/// those an unknown process id.
#[derive(SchemaWrite, SchemaRead, Debug, Clone, Copy, PartialEq, Eq)]
#[wincode(tag_encoding = "u8")]
pub enum Record<'a> {
    Access(PidAccess<'a>),
    /// Sent by the parent once the child exists and before it runs, so every
    /// access of `child_pid` follows this record in the channel.
    ProcessCreated(ProcessCreated),
}

#[derive(SchemaWrite, SchemaRead, Debug, Clone, Copy, PartialEq, Eq)]
pub struct PidAccess<'a> {
    pub pid: u32,
    pub access: PathAccess<'a>,
}

#[derive(SchemaWrite, SchemaRead, Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessCreated {
    pub parent_pid: u32,
    pub child_pid: u32,
}

/// The process id a record carries when its sender didn't say.
pub const UNKNOWN_PID: u32 = 0;
