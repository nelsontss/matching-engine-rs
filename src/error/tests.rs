use super::{CancelError, CheckpointError, Reject};
use crate::order::OrderId;

#[test]
fn reject_messages_describe_the_condition() {
    assert_eq!(
        Reject::QuantityNotPositive.to_string(),
        "quantity must be positive"
    );
    assert_eq!(
        Reject::InsufficientLiquidity.to_string(),
        "insufficient liquidity to fill the order"
    );
    assert_eq!(
        Reject::WouldCross.to_string(),
        "post-only order would cross the book"
    );
    assert_eq!(Reject::QuantityOverflow.to_string(), "quantity overflow");
    assert_eq!(Reject::IdExhausted.to_string(), "order id space exhausted");
}

#[test]
fn cancel_errors_name_the_unknown_identifier() {
    let error = CancelError::Unknown(OrderId::new(7));

    assert_eq!(error.to_string(), "no live order with id 7");
}

#[test]
fn checkpoint_errors_describe_the_problem() {
    assert_eq!(
        CheckpointError::UnsupportedVersion { found: 2 }.to_string(),
        "unsupported checkpoint version 2"
    );
    assert_eq!(
        CheckpointError::DuplicateLevel.to_string(),
        "duplicate checkpoint level"
    );
    assert_eq!(
        CheckpointError::QuantityOverflow.to_string(),
        "checkpoint quantity overflow"
    );
    assert_eq!(
        CheckpointError::IdExhausted.to_string(),
        "checkpoint order id space exhausted"
    );
    assert_eq!(
        CheckpointError::SequenceExhausted.to_string(),
        "checkpoint event sequence exhausted"
    );
}
