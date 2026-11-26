//! Publish callback-scoped arguments through the executable handle facade.

use super::{
    Arc, CALLBACK, Context, Error, Mutex, Object, Result, callbacks::CallbackHandles, failure,
    foreign::Sink, insert, lock, object, variant, wrong,
};
use crate::handles;
use reiny::step::{StepInputs, StepOutputs};

pub(super) struct ExecutableHandles;

impl CallbackHandles for ExecutableHandles {
    fn context(&self, context: Arc<Context>) -> Result<u64> {
        insert(Object::Context(context), true)
    }

    fn invoke(&self, call: &mut dyn FnMut(u64) -> i32) -> Result<()> {
        let sink = insert(Object::ErrorSink(Mutex::new(None)), true)?;
        let code = call(sink);
        let value = object(sink)?;
        let diagnostic = lock(variant!(value, ErrorSink))?.take();
        handles::remove(sink, true).map_err(failure)?;
        if code == 0 {
            return Ok(());
        }
        Err(diagnostic
            .unwrap_or_else(|| Error::new(CALLBACK, format!("foreign callback returned {code}"))))
    }

    fn step(
        &self,
        inputs: StepInputs,
        call: &mut dyn FnMut(u64, u64, u64) -> i32,
    ) -> Result<StepOutputs> {
        let inputs = Borrowed::new(Object::StepInputs(inputs))?;
        let sink = Arc::new(Mutex::new(Sink::new()));
        let output = Borrowed::new(Object::StepSink(sink.clone()))?;
        Sink::collect(&sink, || {
            self.invoke(&mut |errors| call(inputs.0, output.0, errors))
        })
    }
}

struct Borrowed(u64);

impl Borrowed {
    fn new(value: Object) -> Result<Self> {
        insert(value, true).map(Self)
    }
}

impl Drop for Borrowed {
    fn drop(&mut self) {
        if let Err(error) = handles::remove(self.0, true) {
            tracing::error!(%error, "cannot release borrowed callback handle");
        }
    }
}
