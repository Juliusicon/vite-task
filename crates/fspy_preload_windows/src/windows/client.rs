use std::{cell::SyncUnsafeCell, ffi::CStr, mem::MaybeUninit};

use allocator_api2::alloc::Allocator;
use fspy_detours_sys::DetourCopyPayloadToProcess;
use fspy_shared::{
    ipc::{PathAccess, PidAccess, ProcessCreated, Record, channel::Sender},
    windows::{PAYLOAD_ID, Payload},
};
use winapi::{
    shared::minwindef::BOOL,
    um::{
        processthreadsapi::{GetCurrentProcessId, GetProcessId},
        winnt::HANDLE,
    },
};

pub struct Client<'a> {
    payload: Payload<'a>,
    payload_bytes: &'a [u8],
    ipc_sender: Option<Sender>,
    pid: u32,
}

impl<'a> Client<'a> {
    pub fn from_payload_bytes(payload_bytes: &'a [u8], allocator: impl Allocator) -> Self {
        let payload: Payload<'a> = wincode::deserialize_exact(payload_bytes).unwrap();

        // `None` when the channel is already over, which happens when this
        // process starts after the root target exited. Nothing is said
        // about it: a detours DLL writing to the traced process's stderr
        // corrupts whatever that process is printing.
        let ipc_sender = payload.channel_conf.sender(allocator);

        // SAFETY: FFI call without arguments
        let pid = unsafe { GetCurrentProcessId() };
        Self { payload, payload_bytes, ipc_sender, pid }
    }

    pub fn send(&self, access: PathAccess<'_>) {
        let Some(sender) = &self.ipc_sender else {
            return;
        };
        // The intercepted call proceeds whether or not the record could be
        // sent; a detours DLL can never panic its host.
        sender.send(&Record::Access(PidAccess { pid: self.pid, access }));
    }

    pub unsafe fn prepare_child_process(&self, child_handle: HANDLE) -> BOOL {
        // The payload propagates to children unchanged, so forward the bytes
        // this process was given instead of re-serializing.
        // SAFETY: FFI call to DetourCopyPayloadToProcess with valid handle and payload buffer
        let copied = unsafe {
            DetourCopyPayloadToProcess(
                child_handle,
                &PAYLOAD_ID,
                self.payload_bytes.as_ptr().cast(),
                self.payload_bytes.len().try_into().unwrap(),
            )
        };
        // The child is still suspended, so this record precedes all of its
        // accesses in the channel.
        if copied != 0
            && let Some(sender) = &self.ipc_sender
        {
            // SAFETY: FFI call with the child's valid process handle
            let child_pid = unsafe { GetProcessId(child_handle) };
            sender
                .send(&Record::ProcessCreated(ProcessCreated { parent_pid: self.pid, child_pid }));
        }
        copied
    }

    pub const fn ansi_dll_path(&self) -> &'a CStr {
        // SAFETY: payload.ansi_dll_path_with_nul is guaranteed to be a valid null-terminated byte string
        unsafe { CStr::from_bytes_with_nul_unchecked(self.payload.ansi_dll_path_with_nul) }
    }
}

static CLIENT: SyncUnsafeCell<MaybeUninit<Client<'static>>> =
    SyncUnsafeCell::new(MaybeUninit::uninit());

pub unsafe fn set_global_client(client: Client<'static>) {
    // SAFETY: called once during DLL_PROCESS_ATTACH before any concurrent access
    unsafe { *CLIENT.get() = MaybeUninit::new(client) }
}

pub unsafe fn global_client() -> &'static Client<'static> {
    // SAFETY: CLIENT is initialized via set_global_client during DLL_PROCESS_ATTACH
    unsafe { (*CLIENT.get()).assume_init_ref() }
}
