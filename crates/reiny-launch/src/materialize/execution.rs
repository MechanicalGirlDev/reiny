use crate::CancelToken;

use super::{
    AtomicUsize, BTreeMap, Completed, Events, Group, GroupState, Mutex, Ordering, Path,
    PrepareError, Result,
};

pub(super) fn execute_groups<'a>(
    groups: &'a [Group],
    cache: &Path,
    jobs: usize,
    cancel: &CancelToken,
    events: &Events<'_>,
) -> Result<Vec<Completed<'a>>> {
    let next = AtomicUsize::new(0);
    let outputs = Mutex::new(BTreeMap::new());
    let failure = Mutex::new(None);
    std::thread::scope(|scope| {
        for _ in 0..jobs.min(groups.len()) {
            scope.spawn(|| {
                loop {
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    let Some(group) = groups.get(index) else {
                        break;
                    };
                    if cancel.is_cancelled()
                        || failure
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .is_some()
                    {
                        group.event(events, GroupState::Cancelled);
                        continue;
                    }
                    group.event(events, GroupState::Running);
                    let result = group.execute(cache, cancel, events);
                    match result {
                        Ok(completed) => {
                            outputs
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .insert(index, completed);
                        }
                        Err(error) => {
                            let cancelled = error
                                .downcast_ref::<PrepareError>()
                                .is_some_and(|error| matches!(error, PrepareError::Cancelled));
                            group.event(
                                events,
                                if cancelled {
                                    GroupState::Cancelled
                                } else {
                                    GroupState::Failed
                                },
                            );
                            let mut failure = failure
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            if failure.is_none() {
                                *failure = Some(error);
                            }
                            cancel.cancel();
                        }
                    }
                }
            });
        }
    });
    if let Some(error) = failure
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
    {
        return Err(error);
    }
    cancel.check()?;
    Ok(outputs
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .into_values()
        .collect())
}
