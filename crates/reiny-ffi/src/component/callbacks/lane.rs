use super::{
    Arc, CALLBACK, CLOSED, CallbackHandles, Command, Context, Error, Factory, INVALID, Result,
    lock, mpsc,
};
use crate::component::foreign::Tick;
use reiny::step::{StepInputs, StepOutputs, StepTick};
use std::ffi::c_void;

pub(super) struct Lane {
    pub(super) factory: Arc<Factory>,
    pub(super) handles: &'static dyn CallbackHandles,
    pub(super) context: Arc<Context>,
    pub(super) id: u64,
    pub(super) instance: *mut c_void,
}

impl Lane {
    fn prepare(&mut self) -> Result<()> {
        self.instance = self.factory.create_instance(self.handles, self.id)?;
        self.factory
            .prepare_instance(self.handles, self.instance, self.id)
    }

    fn step(&self, tick: StepTick, inputs: StepInputs) -> Result<StepOutputs> {
        {
            let mut phase = lock(&self.context.phase)?;
            if *phase == 2 {
                return Err(Error::new(CLOSED, "step context closed"));
            }
            *phase = 1;
        }
        self.factory
            .step_instance(self.handles, self.instance, self.id, &tick.into(), inputs)
    }

    pub(super) fn serve(&mut self, receiver: &mpsc::Receiver<Command>) {
        let mut created = false;
        let mut stopped = false;
        while let Ok(command) = receiver.recv() {
            let (result, reply) = match command {
                Command::Step(tick, inputs, reply) => {
                    let result = self.step(tick, inputs);
                    if reply.send(result).is_err() {
                        tracing::debug!("step observer cancelled");
                    }
                    continue;
                }
                Command::Prepare(reply) => {
                    let result = self.prepare();
                    created = !self.instance.is_null();
                    (result, reply)
                }
                Command::Run(reply) => {
                    let result = (|| {
                        {
                            let mut phase = lock(&self.context.phase)?;
                            if *phase == 2 {
                                return Err(Error::new(CLOSED, "component stopped before run"));
                            }
                            *phase = 1;
                        }
                        self.factory
                            .run_instance(self.handles, self.instance, self.id)
                    })();
                    (result, reply)
                }
                Command::Stop(reason, reply) => {
                    let result = if created {
                        self.factory
                            .stop_instance(self.handles, self.instance, self.id, reason)
                    } else {
                        Ok(())
                    };
                    stopped = true;
                    if created {
                        self.factory.destroy_instance(&mut self.instance);
                    }
                    if reply.send(result).is_err() {
                        tracing::debug!("stop observer cancelled");
                    }
                    break;
                }
            };
            if reply.send(result).is_err() {
                tracing::debug!("callback observer cancelled");
            }
        }
        if !stopped {
            self.context.close();
            if created {
                if let Err(error) =
                    self.factory
                        .stop_instance(self.handles, self.instance, self.id, 1)
                {
                    tracing::error!(%error, "detached foreign stop failed");
                }
                self.factory.destroy_instance(&mut self.instance);
            }
        }
    }
}

impl Factory {
    fn create_instance(&self, handles: &dyn CallbackHandles, id: u64) -> Result<*mut c_void> {
        let mut instance = std::ptr::null_mut();
        let table = self.table;
        let create = table
            .create
            .ok_or_else(|| Error::new(INVALID, "missing create"))?;
        handles.invoke(&mut |sink| {
            // SAFETY: [FFI/lifetime] table was validated at registration, factory
            // remains owned by the lane, and instance is a writable local slot.
            unsafe { create(table.factory_data, id, &raw mut instance, sink) }
        })?;
        if instance.is_null() {
            return Err(Error::new(CALLBACK, "create succeeded without an instance"));
        }
        Ok(instance)
    }

    fn prepare_instance(
        &self,
        handles: &dyn CallbackHandles,
        instance: *mut c_void,
        id: u64,
    ) -> Result<()> {
        let prepare = self
            .table
            .prepare
            .ok_or_else(|| Error::new(INVALID, "missing prepare"))?;
        handles.invoke(&mut |sink| {
            // SAFETY: [FFI/lifetime] successful create transferred this instance;
            // only the owning lane calls its hooks and callbacks cannot unwind.
            unsafe { prepare(instance, id, sink) }
        })
    }

    fn run_instance(
        &self,
        handles: &dyn CallbackHandles,
        instance: *mut c_void,
        id: u64,
    ) -> Result<()> {
        let run = self
            .table
            .run
            .ok_or_else(|| Error::new(INVALID, "missing run"))?;
        handles.invoke(&mut |sink| {
            // SAFETY: [FFI/lifetime] this lane owns the created instance;
            // stop/destroy cannot run until this callback returns.
            unsafe { run(instance, id, sink) }
        })
    }

    fn step_instance(
        &self,
        handles: &dyn CallbackHandles,
        instance: *mut c_void,
        id: u64,
        tick: &Tick,
        inputs: StepInputs,
    ) -> Result<StepOutputs> {
        let registration = self
            .step
            .as_ref()
            .ok_or_else(|| Error::new(INVALID, "not a step factory"))?;
        handles.step(inputs, &mut |inputs, sink, errors| {
            // SAFETY: [FFI/lifetime] instance is lane-confined; the table owner
            // remains alive. The tick and borrowed handles live through the call.
            unsafe {
                (registration.callback)(
                    instance,
                    id,
                    std::ptr::from_ref(tick),
                    inputs,
                    sink,
                    errors,
                )
            }
        })
    }

    fn stop_instance(
        &self,
        handles: &dyn CallbackHandles,
        instance: *mut c_void,
        id: u64,
        reason: u32,
    ) -> Result<()> {
        let stop = self
            .table
            .stop
            .ok_or_else(|| Error::new(INVALID, "missing stop"))?;
        handles.invoke(&mut |sink| {
            // SAFETY: [FFI/lifetime] this call follows the active callback on the
            // same thread; the instance is retained until the following destroy.
            unsafe { stop(instance, id, reason, sink) }
        })
    }

    fn destroy_instance(&self, instance: &mut *mut c_void) {
        if let Some(destroy) = self.table.destroy_instance {
            // SAFETY: [double-free/lifetime] serve calls destroy exactly once
            // after all hooks return, never concurrently with another callback.
            unsafe {
                destroy(*instance);
            }
            *instance = std::ptr::null_mut();
        }
    }
}

impl Drop for Lane {
    fn drop(&mut self) {
        self.context.close();
        if let Err(error) = crate::handles::remove(self.id, true) {
            tracing::error!(%error, "cannot release borrowed context");
        }
    }
}
