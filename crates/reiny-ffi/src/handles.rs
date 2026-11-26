//! Monotonic handle storage shared by the transport and executable C ABIs.

use std::{
    any::Any,
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock},
};

type Result<T> = std::result::Result<T, String>;
type Value = Arc<dyn Any + Send + Sync>;

enum Slot {
    Reserved,
    Occupied { value: Value, borrowed: bool },
}

struct Registry {
    next: u64,
    slots: HashMap<u64, Slot>,
}

fn registry() -> &'static Mutex<Registry> {
    static REGISTRY: OnceLock<Mutex<Registry>> = OnceLock::new();
    REGISTRY.get_or_init(|| {
        Mutex::new(Registry {
            next: 1,
            slots: HashMap::new(),
        })
    })
}

fn allocate(slot: Slot) -> Result<u64> {
    let mut registry = registry().lock().map_err(|_| "handle registry poisoned")?;
    let id = registry.next;
    registry.next = id.checked_add(1).ok_or("handle space exhausted")?;
    registry.slots.insert(id, slot);
    Ok(id)
}

pub(crate) fn insert<T: Any + Send + Sync>(value: Arc<T>, borrowed: bool) -> Result<u64> {
    allocate(Slot::Occupied { value, borrowed })
}

pub(crate) fn get<T: Any + Send + Sync>(id: u64) -> Result<Option<Arc<T>>> {
    let registry = registry().lock().map_err(|_| "handle registry poisoned")?;
    match registry.slots.get(&id) {
        Some(Slot::Occupied { value, .. }) => Ok(value.clone().downcast().ok()),
        Some(Slot::Reserved) => Ok(None),
        None => Err("invalid or released handle".into()),
    }
}

pub(crate) fn remove(id: u64, borrowed: bool) -> Result<()> {
    let slot = {
        let mut registry = registry().lock().map_err(|_| "handle registry poisoned")?;
        if !borrowed
            && matches!(
                registry.slots.get(&id),
                Some(Slot::Occupied { borrowed: true, .. })
            )
        {
            return Err("borrowed callback handle cannot be released".into());
        }
        registry
            .slots
            .remove(&id)
            .ok_or("invalid or released handle")?
    };
    // Destructors may run foreign code or block. Do not hold the registry lock.
    drop(slot);
    Ok(())
}

pub(crate) struct Reservation(Option<u64>);

impl Reservation {
    pub(crate) fn new() -> Result<Self> {
        allocate(Slot::Reserved).map(|id| Self(Some(id)))
    }

    pub(crate) fn publish<T: Any + Send + Sync>(mut self, value: T) -> Result<u64> {
        let id = self.0.ok_or("reservation lost")?;
        let value = Arc::new(value);
        {
            let mut registry = registry().lock().map_err(|_| "handle registry poisoned")?;
            let slot = registry.slots.get_mut(&id).ok_or("reservation lost")?;
            if !matches!(slot, Slot::Reserved) {
                return Err("handle is not reserved".into());
            }
            *slot = Slot::Occupied {
                value,
                borrowed: false,
            };
        }
        self.0 = None;
        Ok(id)
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Some(id) = self.0
            && let Err(error) = remove(id, true)
        {
            tracing::error!(%error, "cannot remove executable result reservation");
        }
    }
}
