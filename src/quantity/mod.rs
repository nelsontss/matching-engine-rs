//! Checked arithmetic for quantity types.

use orderbook_l2::Quantity;

#[cfg(test)]
mod tests;

/// A quantity type that can detect arithmetic overflow.
pub trait CheckedQuantity: Quantity {
    /// Adds two quantities, returning `None` on overflow.
    fn checked_add(self, other: Self) -> Option<Self>;

    /// Subtracts `other` from `self`, returning `None` on underflow.
    fn checked_sub(self, other: Self) -> Option<Self>;
}

macro_rules! impl_checked_quantity {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl CheckedQuantity for $ty {
                fn checked_add(self, other: Self) -> Option<Self> {
                    <$ty>::checked_add(self, other)
                }

                fn checked_sub(self, other: Self) -> Option<Self> {
                    <$ty>::checked_sub(self, other)
                }
            }
        )+
    };
}

impl_checked_quantity!(
    u8, u16, u32, u64, u128, usize, i8, i16, i32, i64, i128, isize
);
