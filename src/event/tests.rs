use super::Sequence;

#[test]
fn sequence_round_trips_its_raw_value() {
    let sequence = Sequence::new(9);

    assert_eq!(sequence.get(), 9);
}
