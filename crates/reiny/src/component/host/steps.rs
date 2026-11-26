use std::{sync::Arc, time::Duration};

use crate::component::{
    ComponentHost, ComponentInstanceSpec, ComponentRegistry, HostHandle, HostOptions,
    LocalHostOptions, StepHandle, StepLaunchError, options::HostConfiguration, step,
};
use crate::step::StepGraph;

impl ComponentHost {
    /// Launch a local managed graph with explicit, immutable step routes.
    ///
    /// Service components may coexist but cannot be named as step nodes.
    pub fn launch_with_steps(
        registry: Arc<ComponentRegistry>,
        options: HostOptions,
        instances: Vec<ComponentInstanceSpec>,
        graph: StepGraph,
        initial_time: Duration,
    ) -> Result<(HostHandle, StepHandle), StepLaunchError> {
        Self::launch_steps(registry, options.into(), instances, graph, initial_time)
    }

    /// Launch Local managed steps with optional startup and joined-stop budgets.
    ///
    /// Step budgets are chosen separately with `StepHandle::try_step_with_timeout`.
    pub fn launch_local_with_steps(
        registry: Arc<ComponentRegistry>,
        options: LocalHostOptions,
        instances: Vec<ComponentInstanceSpec>,
        graph: StepGraph,
        initial_time: Duration,
    ) -> Result<(HostHandle, StepHandle), StepLaunchError> {
        Self::launch_steps(registry, options.into(), instances, graph, initial_time)
    }

    fn launch_steps(
        registry: Arc<ComponentRegistry>,
        options: HostConfiguration,
        mut instances: Vec<ComponentInstanceSpec>,
        graph: StepGraph,
        initial_time: Duration,
    ) -> Result<(HostHandle, StepHandle), StepLaunchError> {
        if !options.engine.as_any().is::<crate::engine::Local>() {
            return Err(StepLaunchError::UnsupportedEngine);
        }
        let (registry, driver, step_handle) =
            step::adapt_local(registry, &mut instances, graph, initial_time)?;
        let bindings = instances
            .iter()
            .map(|instance| instance.bindings.clone())
            .collect();
        let (handle, control) =
            Self::prepare_steps(Arc::new(registry), options, instances, Some(driver))
                .map_err(StepLaunchError::Host)?;
        tokio::spawn(control.admit_local(bindings));
        Ok((handle, step_handle))
    }
}
