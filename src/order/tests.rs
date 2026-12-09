use super::{NewOrder, OrderId, TimeInForce};
use orderbook_l2::Side;

#[test]
fn buy_defaults_to_the_bid_side_and_good_till_cancelled() {
    let order = NewOrder::buy(100_i64, 5_u64);

    assert_eq!(order.side, Side::Bid);
    assert_eq!(order.price, 100);
    assert_eq!(order.quantity, 5);
    assert_eq!(order.time_in_force, TimeInForce::Gtc);
}

#[test]
fn sell_defaults_to_the_ask_side_and_good_till_cancelled() {
    let order = NewOrder::sell(101_i64, 3_u64);

    assert_eq!(order.side, Side::Ask);
    assert_eq!(order.price, 101);
    assert_eq!(order.quantity, 3);
    assert_eq!(order.time_in_force, TimeInForce::Gtc);
}

#[test]
fn time_in_force_replaces_the_default() {
    let order = NewOrder::buy(100_i64, 5_u64).time_in_force(TimeInForce::Ioc);

    assert_eq!(order.side, Side::Bid);
    assert_eq!(order.time_in_force, TimeInForce::Ioc);
}

#[test]
fn time_in_force_can_be_post_only() {
    let order = NewOrder::sell(101_i64, 3_u64).time_in_force(TimeInForce::PostOnly);

    assert_eq!(order.side, Side::Ask);
    assert_eq!(order.time_in_force, TimeInForce::PostOnly);
}

#[test]
fn order_id_round_trips_its_raw_value() {
    let id = OrderId::new(42);

    assert_eq!(id.get(), 42);
}
