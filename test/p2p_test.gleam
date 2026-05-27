import gleam/float
import gleam/io
import p2p

// ---------- tiny assertion helpers ----------

fn assert_true(cond: Bool, msg: String) {
  case cond {
    True -> Nil
    False -> panic as msg
  }
}

fn assert_equal_float(expected: Float, got: Float, msg: String) {
  let ok = float.absolute_value(expected -. got) <=. 1.0e-9
  assert_true(
    ok,
    msg
      <> " expected "
      <> float.to_string(expected)
      <> " got "
      <> float.to_string(got),
  )
}

// ---------- unit tests: ring math, finger arithmetic ----------

fn test_interval_open_closed_no_wrap() {
  assert_true(p2p.api_in_open_closed(2, 6, 3, 16), "(2,6] should contain 3")
  assert_true(p2p.api_in_open_closed(2, 6, 6, 16), "(2,6] should contain 6")
  assert_true(
    !p2p.api_in_open_closed(2, 6, 2, 16),
    "(2,6] should NOT contain 2",
  )
  assert_true(
    !p2p.api_in_open_closed(2, 6, 7, 16),
    "(2,6] should NOT contain 7",
  )
}

fn test_interval_open_closed_wrap() {
  assert_true(p2p.api_in_open_closed(14, 2, 15, 16), "(14,2] should contain 15")
  assert_true(p2p.api_in_open_closed(14, 2, 0, 16), "(14,2] should contain 0")
  assert_true(
    !p2p.api_in_open_closed(14, 2, 14, 16),
    "(14,2] should NOT contain 14",
  )
  assert_true(
    !p2p.api_in_open_closed(14, 2, 3, 16),
    "(14,2] should NOT contain 3",
  )
}

fn test_interval_open_open() {
  assert_true(p2p.api_in_open_open(2, 6, 3, 16), "(2,6) should contain 3")
  assert_true(!p2p.api_in_open_open(2, 6, 2, 16), "(2,6) should NOT contain 2")
  assert_true(!p2p.api_in_open_open(2, 6, 6, 16), "(2,6) should NOT contain 6")
}

fn test_finger_start_math() {
  assert_true(p2p.api_finger_start(1, 1, 16) == 2, "finger_start(1,1)")
  assert_true(p2p.api_finger_start(1, 2, 16) == 3, "finger_start(1,2)")
  assert_true(p2p.api_finger_start(1, 4, 16) == 9, "finger_start(1,4)")
  assert_true(p2p.api_finger_start(15, 1, 16) == 0, "finger_start(15,1)")
}

// ---------- integration tests: Chord actors, 1 request/sec per peer ----------
// Keep num_requests small to keep the suite fast.

fn test_single_node_zero_hops() {
  let avg = p2p.run_once(1, 1)
  // ~1 second
  assert_equal_float(0.0, avg, "single node average hops")
}

fn test_two_nodes_avg_bound() {
  let avg = p2p.run_once(2, 1)
  assert_true(avg >=. 0.0, "avg >= 0.0 for 2 nodes")
  assert_true(avg <=. 2.0, "avg <= 2.0 for 2 nodes")
}

fn test_eight_nodes_log_bound() {
  let avg = p2p.run_once(8, 1)
  assert_true(avg >=. 0.0, "avg >= 0.0 for 8 nodes")
  assert_true(avg <=. 4.0, "avg <= 4.0 (≈ log2 8) for 8 nodes")
}

fn test_sixteen_nodes_log_bound() {
  let avg = p2p.run_once(16, 1)
  assert_true(avg >=. 0.0, "avg >= 0.0 for 16 nodes")
  assert_true(avg <=. 5.5, "avg <= 5.5 (≈ log2 16) for 16 nodes")
}

// ---------- test runner ----------

pub fn main() {
  // Unit tests
  test_interval_open_closed_no_wrap()
  test_interval_open_closed_wrap()
  test_interval_open_open()
  test_finger_start_math()

  // Integration tests
  test_single_node_zero_hops()
  test_two_nodes_avg_bound()
  test_eight_nodes_log_bound()
  test_sixteen_nodes_log_bound()

  io.println("All tests passed ✓")
}
