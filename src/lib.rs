//! A generic, exchange-agnostic matching engine.
//!
//! An [`Engine`] accepts buy and sell orders, matches them against resting
//! liquidity, and publishes every change as an ordered stream of [`Event`]s.
//!
//! The aggregated view of resting liquidity is an [`orderbook_l2::OrderBook`],
//! exposed read-only through [`Engine::book`]. The engine keeps that view up to
//! date with every fill, rest and cancellation.
//!
//! The engine takes one writer and a totally ordered input stream. It performs
//! no I/O, keeps no balances, and owns no clock. Matching follows price-time
//! priority. Subscriptions share one bounded broadcast buffer: a subscriber
//! that falls behind loses the oldest events, and the sequence numbers of the
//! events it still receives reveal the gap.
//!
//! Commands can instead collect their events synchronously:
//! [`Engine::submit_with_events`], [`Engine::cancel_with_events`],
//! [`Engine::submit_to`], and [`Engine::cancel_to`]. Those methods never touch
//! the bounded broadcast buffer, so a large sweep loses nothing; they advance
//! the sequence but do not publish to broadcast subscribers.
//!
//! [`Engine::checkpoint`] exports the full in-memory state and
//! [`Engine::restore`] validates and rebuilds it. Serialization and durability
//! belong to the caller.
//!
//! Quantities must implement [`CheckedQuantity`]; level and crossing sums are
//! checked, and a command that would overflow is rejected.
//!
//! # Status
//!
//! Submission, cancellation, validation, price-time matching and event
//! publication are implemented.

mod engine;
mod error;
mod event;
mod order;
mod quantity;

#[cfg(any(test, feature = "fuzzing"))]
#[doc(hidden)]
pub mod reference;

pub use engine::{
    CHECKPOINT_FORMAT_VERSION, Checkpoint, CheckpointLevel, CheckpointOrder, DEFAULT_CAPACITY,
    Engine,
};
pub use error::{CancelError, CheckpointError, Reject};
pub use event::{DoneReason, Event, EventKind, Fill, Sequence};
pub use order::{NewOrder, OrderId, RestingOrder, TimeInForce};
pub use orderbook_l2::{Level, Side};
pub use quantity::CheckedQuantity;
