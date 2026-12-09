//! Reasons the engine refuses a command.

use std::error::Error;
use std::fmt::{self, Display, Formatter};

use crate::order::OrderId;

#[cfg(test)]
mod tests;

/// Why an order was refused before it could change anything.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum Reject {
    /// The quantity was zero, or negative for a signed quantity type.
    QuantityNotPositive,
    /// A post-only order would have traded immediately.
    ///
    /// Post-only orders may only add liquidity, so crossing the opposite side
    /// rejects them instead of filling them.
    WouldCross,
    /// The order needed more resting liquidity than the book held.
    ///
    /// Only fill-or-kill orders report this.
    InsufficientLiquidity,
    /// Adding the order to its price level would overflow the quantity type.
    QuantityOverflow,
    /// The engine has exhausted its order id space.
    IdExhausted,
}

impl Display for Reject {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::QuantityNotPositive => formatter.write_str("quantity must be positive"),
            Self::WouldCross => formatter.write_str("post-only order would cross the book"),
            Self::InsufficientLiquidity => {
                formatter.write_str("insufficient liquidity to fill the order")
            }
            Self::QuantityOverflow => formatter.write_str("quantity overflow"),
            Self::IdExhausted => formatter.write_str("order id space exhausted"),
        }
    }
}

impl Error for Reject {}

/// Why an order could not be cancelled.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CancelError {
    /// No live order carries this identity.
    Unknown(OrderId),
}

impl Display for CancelError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unknown(id) => write!(formatter, "no live order with id {}", id.get()),
        }
    }
}

impl Error for CancelError {}

/// Why a checkpoint could not be restored.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum CheckpointError {
    /// The checkpoint was written by an unsupported format version.
    UnsupportedVersion {
        /// The version recorded in the checkpoint.
        found: u16,
    },
    /// The checkpoint's next order id is zero.
    InvalidNextId(OrderId),
    /// An order id in the checkpoint is zero.
    InvalidOrderId(OrderId),
    /// An order id is not below the checkpoint's next order id.
    OrderIdNotBelowNextId(OrderId),
    /// The same order id appears more than once.
    DuplicateOrder(OrderId),
    /// An order has a non-positive remaining quantity.
    NonPositiveQuantity(OrderId),
    /// Two checkpoint levels share a side and price.
    DuplicateLevel,
    /// A checkpoint level contains no orders.
    EmptyLevel,
    /// The restored book would be crossed.
    CrossedBook,
    /// A level's aggregated quantity overflows the quantity type.
    QuantityOverflow,
    /// The checkpoint's next order id leaves no ids available.
    IdExhausted,
    /// The checkpoint's sequence leaves no event sequences available.
    SequenceExhausted,
}

impl Display for CheckpointError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion { found } => {
                write!(formatter, "unsupported checkpoint version {found}")
            }
            Self::InvalidNextId(_) => formatter.write_str("next order id must be positive"),
            Self::InvalidOrderId(id) => write!(formatter, "order id {} must be positive", id.get()),
            Self::OrderIdNotBelowNextId(id) => {
                write!(
                    formatter,
                    "order id {} is not below the next order id",
                    id.get()
                )
            }
            Self::DuplicateOrder(id) => write!(formatter, "duplicate order id {}", id.get()),
            Self::NonPositiveQuantity(id) => {
                write!(formatter, "order {} has a non-positive quantity", id.get())
            }
            Self::DuplicateLevel => formatter.write_str("duplicate checkpoint level"),
            Self::EmptyLevel => formatter.write_str("checkpoint level has no orders"),
            Self::CrossedBook => formatter.write_str("restored book would be crossed"),
            Self::QuantityOverflow => formatter.write_str("checkpoint quantity overflow"),
            Self::IdExhausted => formatter.write_str("checkpoint order id space exhausted"),
            Self::SequenceExhausted => formatter.write_str("checkpoint event sequence exhausted"),
        }
    }
}

impl Error for CheckpointError {}
