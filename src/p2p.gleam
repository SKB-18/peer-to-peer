//// Chord on OTP: one actor per peer + a small coordinator (deadlock-free)

import argv
import gleam/dict
import gleam/float
import gleam/int
import gleam/io
import gleam/list
import gleam/option.{type Option, None, Some}
import gleam/string

import gleam/erlang/process
import gleam/otp/actor

// ───────────────────────────────────────────────────────────────────────────────
// Ring predicates (Chord intervals)
// ───────────────────────────────────────────────────────────────────────────────

fn in_open_closed(a: Int, b: Int, x: Int, _ring: Int) -> Bool {
  let le = x <= b
  let gt = x > a
  let no_wrap = a < b
  let wrap = a >= b
  { no_wrap && gt && le } || { wrap && { gt || le } }
}

fn in_open_open(a: Int, b: Int, x: Int, _ring: Int) -> Bool {
  let lt_b = x < b
  let gt_a = x > a
  let no_wrap = a < b
  let wrap = a >= b
  { no_wrap && gt_a && lt_b } || { wrap && { gt_a || lt_b } }
}

// ───────────────────────────────────────────────────────────────────────────────
// Hashing & ring math
// ───────────────────────────────────────────────────────────────────────────────

fn two_pow(m: Int) -> Int {
  case m {
    0 -> 1
    _ -> 2 * two_pow(m - 1)
  }
}

fn hash_to_ring(x: Int, ring: Int) -> Int {
  let mixed = int.absolute_value(x * 1_103_515_245 + 12_345)
  mixed % ring
}

fn mod_add(x: Int, y: Int, ring: Int) -> Int {
  { { x + y } % ring }
}

fn finger_start(n: Int, i: Int, ring: Int) -> Int {
  mod_add(n, two_pow(i - 1), ring)
}

// ───────────────────────────────────────────────────────────────────────────────
// Peer actor
// ───────────────────────────────────────────────────────────────────────────────

pub type NodeId =
  Int

// replies from lookups
type LookupReply {
  Found(owner: NodeId, hops: Int)
}

// peer messages
type PeerMsg {
  InitPeers(peers: dict.Dict(Int, process.Subject(PeerMsg)))
  WireRing(succ: Int, pred: Int)
  SetFingers(fingers: List(NodeId))
  FindSuccessor(reply: process.Subject(LookupReply), key: Int, hops: Int)
  WriteLocal(key: Int, value: String)

  StartRequests(num_requests: Int, coord: process.Subject(CoordMsg))
  Tick

  // async result from coordinator
  Resolved(hops: Int)

  Stop
}

// coordinator messages
type CoordMsg {
  Start(reply: process.Subject(Float), num_nodes: Int, num_requests: Int)
  Report(hops: Int)
  PeerDone(id: Int)

  // peers ask coordinator to do blocking work
  PutFor(bootstrap: NodeId, key: Int, value: String)
  ResolveFor(peer: process.Subject(PeerMsg), bootstrap: NodeId, key: Int)
}

// peer state
type PeerState {
  PeerState(
    self: process.Subject(PeerMsg),
    id: NodeId,
    m: Int,
    ring: Int,
    successor: NodeId,
    predecessor: Option(NodeId),
    fingers: List(NodeId),
    // length m
    kv: dict.Dict(Int, String),
    peers: dict.Dict(Int, process.Subject(PeerMsg)),
    requests_left: Int,
    r_counter: Int,
    coordinator: Option(process.Subject(CoordMsg)),
  )
}

// start a peer actor; we keep self subject in state for send_after
fn start_peer(
  id: NodeId,
  m: Int,
  ring: Int,
) -> actor.StartResult(process.Subject(PeerMsg)) {
  actor.new_with_initialiser(100, fn(self_subject) {
    let st =
      PeerState(
        self_subject,
        id,
        m,
        ring,
        id,
        // succ placeholder
        None,
        build_same(id, m),
        dict.new(),
        dict.new(),
        0,
        0,
        None,
      )
    actor.initialised(st) |> actor.returning(self_subject) |> Ok
  })
  |> actor.on_message(peer_handle)
  |> actor.start
}

// helper: build [x, x, ..] length m
fn build_same(x: Int, m: Int) -> List(Int) {
  case m {
    0 -> []
    _ -> [x, ..build_same(x, m - 1)]
  }
}

// peer message handler (never blocks!)
fn peer_handle(state: PeerState, msg: PeerMsg) -> actor.Next(PeerState, PeerMsg) {
  case msg {
    Stop -> actor.stop()

    InitPeers(peers) -> actor.continue(PeerState(..state, peers: peers))

    WireRing(succ, pred) ->
      actor.continue(
        PeerState(..state, successor: succ, predecessor: Some(pred)),
      )

    SetFingers(fingers) -> actor.continue(PeerState(..state, fingers: fingers))

    // Chord routing (forwarding only; returns via reply subject)
    FindSuccessor(reply, key, hops) -> {
      let PeerState(
        id: id,
        ring: ring,
        successor: succ,
        fingers: fingers,
        peers: peers,
        ..,
      ) = state
      case in_open_closed(id, succ, key, ring) {
        True -> {
          process.send(reply, Found(succ, hops))
          actor.continue(state)
        }
        False -> {
          let next = closest_preceding_finger(id, key, ring, fingers)
          let forward_id = case next == id {
            True -> succ
            False -> next
          }
          case dict.get(peers, forward_id) {
            Ok(dest) -> {
              process.send(dest, FindSuccessor(reply, key, hops + 1))
              actor.continue(state)
            }
            Error(_) -> actor.continue(state)
          }
        }
      }
    }

    WriteLocal(key, value) -> {
      let PeerState(kv: kv0, ..) = state
      let kv1 = dict.insert(kv0, key, value)
      actor.continue(PeerState(..state, kv: kv1))
    }

    StartRequests(num_requests, coord) -> {
      let st1 =
        PeerState(
          ..state,
          requests_left: num_requests,
          r_counter: 0,
          coordinator: Some(coord),
        )
      // schedule first tick in 1000ms
      let PeerState(self: self, ..) = st1
      let _ = process.send_after(self, 1000, Tick)
      actor.continue(st1)
    }

    // Non-blocking: delegate the work to coordinator and return
    Tick -> {
      let PeerState(
        self: self,
        id: id,
        ring: ring,
        successor: succ,
        peers: _peers,
        requests_left: left,
        r_counter: r,
        coordinator: coord,
        ..,
      ) = state

      case left <= 0 {
        True -> actor.continue(state)
        // done
        False -> {
          let r2 = r + 1
          let value = "v-" <> int.to_string(id) <> "-" <> int.to_string(r2)
          let key_put = hash_to_ring(string.length(value) * 3 + 17, ring)
          let measure_key = hash_to_ring(id * 31 + r2 * 1_664_525, ring)

          // Ask coordinator to do the blocking work
          case coord {
            Some(c) -> {
              process.send(c, PutFor(succ, key_put, value))
              process.send(c, ResolveFor(self, succ, measure_key))
            }
            None -> Nil
          }

          // We'll decrement on Resolved(hops). Keep 1 req/sec by scheduling in Resolved.
          actor.continue(PeerState(..state, r_counter: r2))
        }
      }
    }

    // Coordinator replied with a hop count; now account + schedule next tick or finish
    Resolved(hops) -> {
      let PeerState(self: self, requests_left: left, coordinator: coord, ..) =
        state

      // report to coordinator
      case coord {
        Some(c) -> process.send(c, Report(hops))
        None -> Nil
      }

      let left2 = left - 1

      // notify coordinator when finished
      case left2 <= 0 {
        True ->
          case coord {
            Some(c) -> process.send(c, PeerDone(state.id))
            None -> Nil
          }
        False -> {
          // schedule next tick (1s)
          let _ = process.send_after(self, 1000, Tick)
          Nil
        }
      }

      actor.continue(PeerState(..state, requests_left: left2))
    }
  }
}

// closest_preceding_finger uses finger table to step towards key
fn closest_preceding_finger(
  self_id: Int,
  k: Int,
  ring: Int,
  fingers: List(Int),
) -> Int {
  cpf_from_list(self_id, k, ring, list.reverse(fingers))
}

fn cpf_from_list(self_id: Int, k: Int, ring: Int, xs: List(Int)) -> Int {
  case xs {
    [] -> self_id
    [f, ..rest] ->
      case in_open_open(self_id, k, f, ring) {
        True -> f
        False -> cpf_from_list(self_id, k, ring, rest)
      }
  }
}

// ───────────────────────────────────────────────────────────────────────────────
// Coordinator actor: spawns peers, wires ring, computes fingers, collects stats
// ───────────────────────────────────────────────────────────────────────────────

type CoordState {
  CoordState(
    self: process.Subject(CoordMsg),
    m: Int,
    ring: Int,
    num_nodes: Int,
    num_requests: Int,
    // topology
    peers: dict.Dict(Int, process.Subject(PeerMsg)),
    // id -> subject
    sorted_ids: List(Int),
    // stats
    total_hops: Int,
    total_requests: Int,
    finished: Int,
    // main's reply subject (we reply with final avg)
    client: Option(process.Subject(Float)),
  )
}

fn start_coordinator(m: Int) -> actor.StartResult(process.Subject(CoordMsg)) {
  actor.new_with_initialiser(100, fn(self_subject) {
    let st =
      CoordState(
        self_subject,
        m,
        two_pow(m),
        0,
        0,
        dict.new(),
        [],
        0,
        0,
        0,
        None,
      )
    actor.initialised(st) |> actor.returning(self_subject) |> Ok
  })
  |> actor.on_message(coord_handle)
  |> actor.start
}

fn coord_handle(
  state: CoordState,
  msg: CoordMsg,
) -> actor.Next(CoordState, CoordMsg) {
  case msg {
    Start(reply, num_nodes, num_requests) -> {
      let CoordState(self: self, m: m, ring: ring, ..) = state

      // 1) unique, sorted IDs
      let ids0 = build_ids_unique(m, num_nodes)
      let sorted = sort_unique(ids0)

      // 2) start peers
      let #(peer_map, _) = start_peers(sorted, m, ring, dict.new())

      // 3) peers map
      broadcast(peer_map, fn(_, s) { process.send(s, InitPeers(peer_map)) })

      // 4) wire ring succ/pred
      wire_ring(sorted, peer_map)

      // 5) compute and push finger tables (no routing here, avoids deadlock)
      push_fingers(sorted, m, ring, peer_map)

      // 6) begin traffic (1 req/sec * num_requests)
      broadcast(peer_map, fn(_, s) {
        process.send(s, StartRequests(num_requests, self))
      })

      let st1 =
        CoordState(
          self,
          m,
          ring,
          list.length(sorted),
          num_requests,
          peer_map,
          sorted,
          0,
          0,
          0,
          Some(reply),
        )
      actor.continue(st1)
    }

    // hop accounting
    Report(hops) ->
      actor.continue(
        CoordState(
          ..state,
          total_hops: state.total_hops + hops,
          total_requests: state.total_requests + 1,
        ),
      )

    // completion
    PeerDone(_id) -> {
      let done = state.finished + 1
      case done == state.num_nodes {
        True -> {
          let avg = case state.total_requests {
            0 -> 0.0
            _ ->
              int.to_float(state.total_hops)
              /. int.to_float(state.total_requests)
          }

          case state.client {
            Some(client) -> process.send(client, avg)
            None -> Nil
          }

          broadcast(state.peers, fn(_, s) { process.send(s, Stop) })
          actor.stop()
        }
        False -> actor.continue(CoordState(..state, finished: done))
      }
    }

    // ── FIX: offload blocking work to short-lived workers ────────────────────
    PutFor(bootstrap, key, value) -> {
      // use helper to fetch the bootstrap subject, then spawn a worker
      let lookup = lookup_subject(state, bootstrap)
      let peers_map = state.peers
      let _ =
        process.spawn(fn() {
          let Found(owner, _) =
            process.call_forever(lookup, FindSuccessor(_, key, 0))
          case dict.get(peers_map, owner) {
            Ok(owner_subj) -> process.send(owner_subj, WriteLocal(key, value))
            Error(_) -> Nil
          }
        })
      actor.continue(state)
    }

    ResolveFor(peer, bootstrap, key) -> {
      let lookup = lookup_subject(state, bootstrap)
      let _ =
        process.spawn(fn() {
          let Found(_owner, hops) =
            process.call_forever(lookup, FindSuccessor(_, key, 0))
          process.send(peer, Resolved(hops))
        })
      actor.continue(state)
    }
  }
}

// helper: get subject by id (safe as we wire before use)
fn lookup_subject(st: CoordState, id: Int) -> process.Subject(PeerMsg) {
  case dict.get(st.peers, id) {
    Ok(s) -> s
    Error(_) -> panic as "subject not found"
  }
}

// start each peer; return id->subject map
fn start_peers(
  ids: List(Int),
  m: Int,
  ring: Int,
  acc: dict.Dict(Int, process.Subject(PeerMsg)),
) -> #(dict.Dict(Int, process.Subject(PeerMsg)), Int) {
  case ids {
    [] -> #(acc, 0)
    [id, ..rest] -> {
      let assert Ok(actor.Started(_, subj)) = start_peer(id, m, ring)
      let acc2 = dict.insert(acc, id, subj)
      start_peers(rest, m, ring, acc2)
    }
  }
}

// wire ring: succ/pred per sorted index
fn wire_ring(sorted: List(Int), peers: dict.Dict(Int, process.Subject(PeerMsg))) {
  let len = list.length(sorted)
  wire_ring_i(sorted, peers, len, 0)
}

fn wire_ring_i(
  sorted: List(Int),
  peers: dict.Dict(Int, process.Subject(PeerMsg)),
  len: Int,
  i: Int,
) -> Nil {
  case i >= len {
    True -> Nil
    False -> {
      let id = at(sorted, i)
      let succ = at(sorted, { { i + 1 } % len })
      let pred = at(sorted, { { i + len - 1 } % len })
      case dict.get(peers, id) {
        Ok(subj) -> process.send(subj, WireRing(succ, pred))
        Error(_) -> Nil
      }
      wire_ring_i(sorted, peers, len, i + 1)
    }
  }
}

// compute fingers centrally and push to peers
fn push_fingers(
  sorted: List(Int),
  m: Int,
  ring: Int,
  peers: dict.Dict(Int, process.Subject(PeerMsg)),
) -> Nil {
  push_fingers_i(sorted, sorted, m, ring, peers)
}

fn push_fingers_i(
  all_ids: List(Int),
  todo_ids: List(Int),
  m: Int,
  ring: Int,
  peers: dict.Dict(Int, process.Subject(PeerMsg)),
) -> Nil {
  case todo_ids {
    [] -> Nil
    [id, ..rest] -> {
      let fingers = compute_fingers_for_id(id, all_ids, m, ring)
      case dict.get(peers, id) {
        Ok(subj) -> process.send(subj, SetFingers(fingers))
        Error(_) -> Nil
      }
      push_fingers_i(all_ids, rest, m, ring, peers)
    }
  }
}

fn compute_fingers_for_id(
  id: Int,
  sorted: List(Int),
  m: Int,
  ring: Int,
) -> List(Int) {
  compute_fingers_loop(id, sorted, m, ring, 1, [])
}

fn compute_fingers_loop(
  id: Int,
  sorted: List(Int),
  m: Int,
  ring: Int,
  i: Int,
  acc: List(Int),
) -> List(Int) {
  case i > m {
    True -> list.reverse(acc)
    False -> {
      let start = finger_start(id, i, ring)
      let f = successor_of_value(start, sorted)
      compute_fingers_loop(id, sorted, m, ring, i + 1, [f, ..acc])
    }
  }
}

// successor of arbitrary value x from the sorted ID list
fn successor_of_value(x: Int, sorted: List(Int)) -> Int {
  case sorted {
    [] -> x
    [h, ..t] -> succ_value_find(x, h, t, h)
  }
}

fn succ_value_find(x: Int, current: Int, rest: List(Int), first: Int) -> Int {
  case rest {
    [] ->
      case current >= x {
        True -> current
        False -> first
      }
    [h, ..t] ->
      case current >= x {
        True -> current
        False -> succ_value_find(x, h, t, first)
      }
  }
}

// small utils used by coordinator

fn at(xs: List(Int), idx: Int) -> Int {
  at_loop(xs, idx, 0)
}

fn at_loop(xs: List(Int), idx: Int, i: Int) -> Int {
  case xs {
    [] -> 0
    [h, ..t] ->
      case i == idx {
        True -> h
        False -> at_loop(t, idx, i + 1)
      }
  }
}

fn broadcast(
  peers: dict.Dict(Int, process.Subject(PeerMsg)),
  f: fn(Int, process.Subject(PeerMsg)) -> Nil,
) -> Nil {
  broadcast_list(dict.to_list(peers), f)
}

fn broadcast_list(
  items: List(#(Int, process.Subject(PeerMsg))),
  f: fn(Int, process.Subject(PeerMsg)) -> Nil,
) -> Nil {
  case items {
    [] -> Nil
    [#(id, s), ..rest] -> {
      f(id, s)
      broadcast_list(rest, f)
    }
  }
}

// unique ids via your hash_to_ring; keep generating until we have N distinct
fn build_ids_unique(m: Int, n: Int) -> List(Int) {
  build_ids_acc(m, n, 0, [])
}

fn build_ids_acc(m: Int, n: Int, seed: Int, acc: List(Int)) -> List(Int) {
  case list.length(sort_unique(acc)) >= n {
    True -> sort_unique(acc)
    False -> {
      let ring = two_pow(m)
      let id = hash_to_ring(seed + 1, ring)
      build_ids_acc(m, n, seed + 17, [id, ..acc])
    }
  }
}

fn sort_unique(xs: List(Int)) -> List(Int) {
  case xs {
    [] -> []
    [h, ..t] -> {
      let acc = sort_unique(t)
      case contains(acc, h) {
        True -> acc
        False -> insert_sorted(acc, h)
      }
    }
  }
}

fn contains(xs: List(Int), x: Int) -> Bool {
  case xs {
    [] -> False
    [h, ..t] ->
      case h == x {
        True -> True
        False -> contains(t, x)
      }
  }
}

fn insert_sorted(xs: List(Int), x: Int) -> List(Int) {
  case xs {
    [] -> [x]
    [h, ..t] ->
      case x <= h {
        True -> [x, h, ..t]
        False -> [h, ..insert_sorted(t, x)]
      }
  }
}

// --- test helpers (public) ----------------------------------------------------

pub fn run_once(num_nodes: Int, num_requests: Int) -> Float {
  let m = 16
  let assert Ok(actor.Started(_, coord)) = start_coordinator(m)
  process.call_forever(coord, Start(_, num_nodes, num_requests))
}

pub fn api_in_open_closed(a: Int, b: Int, x: Int, ring: Int) -> Bool {
  in_open_closed(a, b, x, ring)
}

pub fn api_in_open_open(a: Int, b: Int, x: Int, ring: Int) -> Bool {
  in_open_open(a, b, x, ring)
}

pub fn api_finger_start(n: Int, i: Int, ring: Int) -> Int {
  finger_start(n, i, ring)
}

// ───────────────────────────────────────────────────────────────────────────────
// CLI entrypoint (blocks until coordinator replies with final average)
// ───────────────────────────────────────────────────────────────────────────────

pub fn main() {
  // Accept: gleam run -- <numNodes> <numRequests>
  case argv.load().arguments {
    [nodes_str, reqs_str] -> {
      let nodes_res = int.parse(nodes_str)
      let reqs_res = int.parse(reqs_str)
      case nodes_res {
        Ok(num_nodes) ->
          case reqs_res {
            Ok(num_requests) -> {
              let m = 16
              let assert Ok(actor.Started(_, coord)) = start_coordinator(m)
              let avg: Float =
                process.call_forever(coord, Start(_, num_nodes, num_requests))
              io.println("Average hops: " <> float.to_string(avg))
            }
            Error(_) -> usage()
          }
        Error(_) -> usage()
      }
    }
    _ -> usage()
  }
}

fn usage() {
  io.println("Usage: gleam run -- <numNodes> <numRequests>")
}
