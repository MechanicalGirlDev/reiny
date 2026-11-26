use super::{
    Adapter, CLOSED, Command, ComponentContext, ComponentFuture, Error, Registered, StopReason,
    oneshot,
};
use reiny::component::{StepComponent, StepComponentFactory};
use reiny::step::{NodeError, StepFuture, StepInputs, StepTick};

impl StepComponentFactory for Registered {
    fn create(&self, _config: Option<&toml::Table>) -> reiny::Result<Box<dyn StepComponent>> {
        Ok(Box::new(Adapter {
            factory: self.factory.clone(),
            lanes: self.lanes.clone(),
            handles: self.handles,
            sender: None,
            context: None,
            _claim: self.lanes.add()?,
        }))
    }
}

impl StepComponent for Adapter {
    fn prepare<'a>(&'a mut self, context: &'a ComponentContext) -> ComponentFuture<'a> {
        self.prepare_lane(context)
    }

    fn step<'a>(
        &'a mut self,
        _context: &'a ComponentContext,
        tick: StepTick,
        inputs: StepInputs,
    ) -> StepFuture<'a> {
        Box::pin(async move {
            let result = async {
                let (reply, result) = oneshot::channel();
                self.sender
                    .as_ref()
                    .ok_or_else(|| Error::new(CLOSED, "step lane not started"))?
                    .send(Command::Step(tick, inputs, reply))
                    .map_err(|_| Error::new(CLOSED, "step lane closed"))?;
                result
                    .await
                    .map_err(|_| Error::new(CLOSED, "step lane terminated"))?
            }
            .await;
            result.map_err(|error| NodeError {
                message: error.to_string(),
            })
        })
    }

    fn stop<'a>(
        &'a mut self,
        _context: &'a ComponentContext,
        reason: StopReason,
    ) -> ComponentFuture<'a> {
        self.stop_lane(reason)
    }
}
