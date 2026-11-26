//! Callback arguments and lane-scoped step output storage shared by both ABI facades.

use super::{Duration, Error, INVALID, Mutex, Result, STATE, UNSUPPORTED, lock};
use reiny::step::{StepOutputs, StepTick, StepValue};
use serde::Deserialize;
use std::ffi::c_void;

pub(super) type Create = unsafe extern "C" fn(*mut c_void, u64, *mut *mut c_void, u64) -> i32;
pub(super) type Hook = unsafe extern "C" fn(*mut c_void, u64, u64) -> i32;
pub(super) type Stop = unsafe extern "C" fn(*mut c_void, u64, u32, u64) -> i32;
pub(super) type Destroy = unsafe extern "C" fn(*mut c_void);
pub(super) type StepCallback =
    unsafe extern "C" fn(*mut c_void, u64, *const Tick, u64, u64, u64) -> i32;

#[repr(C)]
#[derive(Clone, Copy)]
pub(crate) struct FactoryV1 {
    pub(crate) struct_size: u32,
    pub(crate) abi_major: u32,
    pub(crate) flags: u32,
    pub(crate) mode: u32,
    pub(crate) factory_data: *mut c_void,
    pub(crate) create: Option<Create>,
    pub(crate) prepare: Option<Hook>,
    pub(crate) run: Option<Hook>,
    pub(crate) stop: Option<Stop>,
    pub(crate) destroy_instance: Option<Destroy>,
    pub(crate) release_factory: Option<Destroy>,
}

// SAFETY: [Send/Sync] registration requires factory_data to support concurrent
// creates on separate instance lanes. The table is immutable and callback code
// lives until the last registration/lane claim is gone. Instance pointers never
// enter this table and are confined to one lane.
unsafe impl Send for FactoryV1 {}
// SAFETY: [Send/Sync] the same registration contract synchronizes factory_data;
// sharing this immutable copied table introduces no additional mutation.
unsafe impl Sync for FactoryV1 {}

impl FactoryV1 {
    pub(super) fn validate(&self) -> Result<()> {
        if usize::try_from(self.struct_size).ok() != Some(std::mem::size_of::<Self>())
            || self.abi_major != 1
            || self.flags != 0
        {
            return Err(Error::new(
                INVALID,
                "invalid factory ABI size, version or flags",
            ));
        }
        if self.mode != 1 {
            return Err(Error::new(
                UNSUPPORTED,
                "only service factories are supported",
            ));
        }
        if self.create.is_none()
            || self.prepare.is_none()
            || self.run.is_none()
            || self.stop.is_none()
            || self.destroy_instance.is_none()
        {
            return Err(Error::new(INVALID, "missing service callback"));
        }
        Ok(())
    }
}

pub(super) struct Sink {
    owner: std::thread::ThreadId,
    outputs: StepOutputs,
}

impl Sink {
    pub(super) fn new() -> Self {
        Self {
            owner: std::thread::current().id(),
            outputs: StepOutputs::new(),
        }
    }

    pub(super) fn set(&mut self, port: String, value: StepValue) -> Result<()> {
        if self.owner != std::thread::current().id() {
            return Err(Error::new(STATE, "step outputs require the callback lane"));
        }
        if self.outputs.contains_key(&port) {
            return Err(Error::new(STATE, "duplicate step output"));
        }
        self.outputs.insert(port, value);
        Ok(())
    }

    /// Expose output only after successful callback completion.
    pub(super) fn collect(
        sink: &Mutex<Self>,
        call: impl FnOnce() -> Result<()>,
    ) -> Result<StepOutputs> {
        call()?;
        Ok(std::mem::take(&mut lock(sink)?.outputs))
    }
}

#[repr(C)]
#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Time {
    pub(super) secs: u64,
    pub(super) nanos: u32,
}

impl Time {
    pub(super) fn duration(self) -> Result<Duration> {
        if self.nanos >= 1_000_000_000 {
            return Err(Error::new(INVALID, "nanoseconds must be normalized"));
        }
        Ok(Duration::new(self.secs, self.nanos))
    }
}

impl From<Duration> for Time {
    fn from(time: Duration) -> Self {
        Self {
            secs: time.as_secs(),
            nanos: time.subsec_nanos(),
        }
    }
}

#[repr(C)]
pub(crate) struct Tick {
    epoch: u64,
    index: u64,
    start: Time,
    dt: Time,
    end: Time,
}

impl From<StepTick> for Tick {
    fn from(tick: StepTick) -> Self {
        Self {
            epoch: tick.id.epoch.get(),
            index: tick.id.index,
            start: tick.start.into(),
            dt: tick.dt.into(),
            end: tick.end.into(),
        }
    }
}
