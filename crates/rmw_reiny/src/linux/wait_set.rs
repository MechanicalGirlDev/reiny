//! Wait sets. What a wait needs lives only as long as the wait, so a wait set is just a handle.

use std::ffi::c_void;
use std::sync::Arc;
use std::time::Duration;

use super::client::Client;
use super::context::Context;
use super::ffi::{Fail, IDENTIFIER, Result, data};
use super::service::Service;
use super::subscription::{Subscription, wait_event};
use super::sys::{
    self, rmw_context_t, rmw_guard_condition_t, rmw_ret_t, rmw_time_t, rmw_wait_set_t,
};
use super::waiting::{Guard, Waitable, wait};

handle!(rmw_wait_set_t, (), "wait set");

/// One array of things to wait for. ROS hands over the `data` of each handle, and wants those
/// that are not ready set to null.
#[derive(Clone, Copy)]
struct Entries(*mut *mut c_void, usize);

impl Entries {
    /// # Safety
    /// `set` is null or points to a live array struct, and `parts` reads its fields.
    unsafe fn of<T>(
        set: *const T,
        parts: impl Fn(&T) -> (*mut *mut c_void, usize),
    ) -> Result<Self> {
        // SAFETY: null or live by the caller's word.
        let (entries, count) = unsafe { set.as_ref() }.map_or((std::ptr::null_mut(), 0), parts);
        let entries = Self(entries, count);
        // SAFETY: the array is there and has `count` entries.
        let is_null = |slot: *mut *mut c_void| unsafe { *slot }.is_null();
        if count > 0 && (entries.0.is_null() || entries.slots().any(is_null)) {
            return Err(Fail::invalid("an entry to wait for is null"));
        }
        Ok(entries)
    }

    fn slots(self) -> impl Iterator<Item = *mut *mut c_void> {
        // The pointers stay inside the array: `of` was given its length.
        (0..self.1).map(move |index| self.0.wrapping_add(index))
    }
}

exports! {
    fn rmw_create_wait_set(
        context: *mut rmw_context_t,
        // No limit: a wait set of rclcpp grows later, and rcl does not say so here.
        _max_conditions: usize,
    ) -> *mut rmw_wait_set_t {
        // SAFETY: null or a context.
        unsafe { Context::running(context)? };
        Ok(Box::into_raw(Box::new(rmw_wait_set_t {
            implementation_identifier: IDENTIFIER.as_ptr(),
            guard_conditions: std::ptr::null_mut(),
            data: std::ptr::NonNull::<()>::dangling().as_ptr().cast(),
        })))
    }

    fn rmw_destroy_wait_set(set: *mut rmw_wait_set_t) -> rmw_ret_t {
        // SAFETY: null or live, and the caller gives it up with this call.
        unsafe {
            data(set)?;
            drop(Box::from_raw(set));
        }
        Ok(())
    }

    fn rmw_wait(
        subscriptions: *mut sys::rmw_subscriptions_t,
        guard_conditions: *mut sys::rmw_guard_conditions_t,
        services: *mut sys::rmw_services_t,
        clients: *mut sys::rmw_clients_t,
        events: *mut sys::rmw_events_t,
        set: *mut rmw_wait_set_t,
        timeout: *const rmw_time_t,
    ) -> rmw_ret_t {
        // SAFETY: each is null or what the header asks for, and only this call uses them now.
        let (subscriptions, guards, services, clients, events, timeout) = unsafe {
            data(set)?;
            (
                Entries::of(subscriptions, |set| (set.subscribers, set.subscriber_count))?,
                Entries::of(guard_conditions, |set| {
                    (set.guard_conditions, set.guard_condition_count)
                })?,
                Entries::of(services, |set| (set.services, set.service_count))?,
                Entries::of(clients, |set| (set.clients, set.client_count))?,
                Entries::of(events, |set| (set.events, set.event_count))?,
                timeout.as_ref().map(duration),
            )
        };
        // All slots are read before the first one is set to null.
        let mut slots = Vec::new();
        let mut silent = Vec::new();
        let mut all: Vec<Arc<dyn Waitable>> = Vec::new();
        let mut hang = |slot: *mut *mut c_void, waitable: Option<Arc<dyn Waitable>>| {
            if let Some(waitable) = waitable {
                slots.push(slot);
                all.push(waitable);
            } else {
                // Nothing can arrive there.
                silent.push(slot);
            }
        };
        // SAFETY: the slots lie in their arrays. Each holds the data of a live handle of its
        // kind, as `of` has seen, whose state is shared here: it outlives the wait even if the
        // handle does not.
        unsafe {
            for slot in subscriptions.slots() {
                let queue = (*(*slot).cast::<Subscription>()).queue();
                hang(slot, queue.map(|queue| queue as Arc<dyn Waitable>));
            }
            for slot in guards.slots() {
                hang(slot, Some(Arc::<Guard>::clone(&*(*slot).cast::<Arc<Guard>>())));
            }
            for slot in services.slots() {
                hang(slot, (*(*slot).cast::<Service>()).waitable());
            }
            for slot in clients.slots() {
                hang(slot, Some((*(*slot).cast::<Client>()).waitable()));
            }
            for slot in events.slots() {
                hang(slot, wait_event((*slot).cast())?);
            }
        }
        let ready = wait(&all, timeout);
        let unready = slots.into_iter().zip(&ready).filter(|(_, ready)| !**ready);
        for slot in silent.into_iter().chain(unready.map(|(slot, _)| slot)) {
            // SAFETY: a slot of one of the arrays.
            unsafe { slot.write(std::ptr::null_mut()) };
        }
        if ready.contains(&true) {
            Ok(())
        } else {
            Err(Fail { code: sys::RMW_RET_TIMEOUT, text: String::new() })
        }
    }
}

fn duration(time: &rmw_time_t) -> Duration {
    Duration::from_secs(time.sec).saturating_add(Duration::from_nanos(time.nsec))
}

// The guard conditions of ROS hold `Arc<Guard>`, which `rmw_wait` relies on.
const _: fn(&<rmw_guard_condition_t as super::ffi::Handle>::Data) -> &Arc<Guard> = |guard| guard;
