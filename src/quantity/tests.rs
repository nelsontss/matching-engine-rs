use super::CheckedQuantity;

#[test]
fn unsigned_addition_reports_overflow() {
    assert_eq!(CheckedQuantity::checked_add(u64::MAX, 1), None);
    assert_eq!(CheckedQuantity::checked_add(1_u64, 2), Some(3));
}

#[test]
fn signed_subtraction_reports_underflow() {
    assert_eq!(CheckedQuantity::checked_sub(i64::MIN, 1), None);
    assert_eq!(CheckedQuantity::checked_sub(2_i64, 5), Some(-3));
}
