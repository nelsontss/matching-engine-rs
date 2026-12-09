use matching_engine_rs::{Engine, NewOrder, OrderId};

pub type TestEngine = Engine<i64, u64>;

pub fn with_asks_at(price: i64, count: usize) -> TestEngine {
    let mut engine = TestEngine::new();
    for _ in 0..count {
        engine.submit(NewOrder::sell(price, 1)).unwrap();
    }
    engine
}

pub fn with_asks_at_ids(price: i64, count: usize) -> (TestEngine, Vec<OrderId>) {
    let mut engine = TestEngine::new();
    let ids = (0..count)
        .map(|_| engine.submit(NewOrder::sell(price, 1)).unwrap())
        .collect();
    (engine, ids)
}

pub fn with_ask_levels(count: usize) -> TestEngine {
    let mut engine = TestEngine::new();
    for index in 0..count {
        engine
            .submit(NewOrder::sell(100 + index as i64, 1))
            .unwrap();
    }
    engine
}

pub fn with_bids_at(price: i64, count: usize) -> (TestEngine, Vec<OrderId>) {
    let mut engine = TestEngine::new();
    let ids = (0..count)
        .map(|_| engine.submit(NewOrder::buy(price, 1)).unwrap())
        .collect();
    (engine, ids)
}

pub fn with_bid_levels(count: usize) -> TestEngine {
    let mut engine = TestEngine::new();
    for index in 0..count {
        engine.submit(NewOrder::buy(100 + index as i64, 1)).unwrap();
    }
    engine
}

pub fn bid_orders(start: i64, count: usize) -> Vec<NewOrder<i64, u64>> {
    (0..count)
        .map(|index| NewOrder::buy(start + index as i64, 1))
        .collect()
}

pub fn middle_out(count: usize) -> Vec<usize> {
    let mut order = Vec::with_capacity(count);
    if count == 0 {
        return order;
    }

    let middle = count / 2;
    order.push(middle);

    let mut offset = 1;
    while order.len() < count {
        if middle >= offset {
            order.push(middle - offset);
        }
        if middle + offset < count {
            order.push(middle + offset);
        }
        offset += 1;
    }

    order
}
