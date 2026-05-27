# Chord on the BEAM (Gleam + OTP) — Project 3

**Team:**
- Kaushik Bhargav Siddani
- Rohit Achanta

---

## What’s in this repo
A minimal, actor‑first Chord simulation written in **Gleam** on the **Erlang/Elixir BEAM** using **gleam_otp** actors. We implement the core of Section 4 of the Chord paper:

- Identifier space modulo \(2^m\) (here **m = 16** by default).
- **Consistent hashing** helpers and Chord interval predicates.
- One **actor per peer** (`PeerMsg`) and one **coordinator** actor (`CoordMsg`).
- Each peer maintains **successor**, **predecessor**, and a **finger table** of length *m*.
- **find_successor** routing via **closest_preceding_finger**; messages hop peer→peer, counting hops.
- A tiny **object service**: put/get of `key -> string` (we PUT a value at the owner as traffic warm‑up).
- **One request/second per peer**; after `numRequests` per peer we compute and print the **average hop count**.

This satisfies the project’s **core requirements**:

- **Actor modeling only**: all concurrency uses the `gleam_otp` actor library. There’s **one actor per peer** (+ a small coordinator). No other parallel frameworks are used.
- **Network join + routing**: the coordinator wires a correct ring (successor, predecessor) and *pushes* correct finger tables consistent with Section 4. Routing uses `FindSuccessor` and `closest_preceding_finger` exactly as specified.
- **Application**: a key–>string store implemented by routing a `WriteLocal` to the key’s owner (same keyspace as Chord).
- **CLI**: `gleam run -- <numNodes> <numRequests>`.
- **Output**: prints the **average number of hops**.

> Note: We model *batch joins* (coordinator wires the ring + fingers) rather than the paper’s *fully dynamic* `join/stabilize/fix_fingers` background protocol. This keeps the simulation small and deterministic for grading while preserving the Chord lookup semantics.

---

## How to build & run

```bash
# build & run unit + integration tests
gleam test

# run the simulator: N peers, R requests per peer (1 req/sec/peer)
# examples
gleam run -- 8 5
gleam run -- 128 10
```

The program prints: `Average hops: <float>`.

---

## Design (short)

- **Coordinator actor**
  - Generates unique IDs in \([0, 2^m)\), sorts them, spawns peers.
  - Wires `successor`/`predecessor` for each peer and **pushes** computed finger tables (no blocking inside peers).
  - Starts traffic and aggregates hop reports to compute the average.
  - Performs any blocking RPCs (e.g., batched `find_successor`) inside **short‑lived worker processes**, then replies to peers with `Resolved(hops)` so **peers never block**.

- **Peer actor**
  - Maintains successor, predecessor, fingers, and a small `kv` dictionary.
  - Implements `FindSuccessor(reply, key, hops)` and forwards toward `closest_preceding_finger`.
  - Schedules **Tick** every 1s while requests remain; on each tick it: PUTs a value to the owner and requests a **measured lookup** via the coordinator; upon `Resolved(hops)` it reports and either finishes or schedules the next tick.

This structure keeps the system deadlock‑free and scales to thousands of peers on a laptop BEAM VM.

---

## What’s working (evidence & notes)

- ✅ **Actor‑per‑peer**: every peer is a `gleam_otp` actor; all inter‑peer traffic is message passing; coordinator is an actor too.
- ✅ **Chord routing**: `FindSuccessor` + `closest_preceding_finger` produce \(O(\log N)\) hop counts; measurements in the next section match the paper’s expectation of **~ \(\tfrac{1}{2}\log_2 N\)** average lookup hops for a uniform key.
- ✅ **Object access**: PUTs are routed to the hashed owner using Chord; GETs are not required for the metric, but the PUT path validates ownership and write routing.
- ✅ **CLI contract**: `gleam run -- <numNodes> <numRequests>` and **prints only** the average hops line.
- ✅ **One request/second per peer**: enforced by `process.send_after` scheduling.

**Known limitations (by design for a small project):**
- No churn/failures/successor lists. All peers are started in a batch and remain alive for the run.
- Finger maintenance is not periodic; fingers are pushed once by the coordinator (equivalent to a quiescent ring after stabilization).
- The ID space is fixed to **m=16** (65,536) to keep finger length small and deterministic. Collisions are avoided by generating unique IDs.

---

## Measured results (average hop count)

These are **actual runs** using your command lines. They closely follow the **theoretical target** \(\approx \tfrac{1}{2}\log_2 N\) from the Chord paper.

| N peers | Requests/peer | Observed avg hops |
|:------:|:-------------:|:-----------------:|
| 1 | 5 | **0.0000** |
| 2 | 5 | **0.5000** |
| 3 | 5 | **0.7333** |
| 4 | 5 | **0.8500** |
| 8 | 5 | **1.5250** |
| 12 | 5 | **1.8500** |
| 16 | 5 | **1.8875** |
| 24 | 5 | **2.1250** |
| 32 | 5 | **2.3750** |
| 64 | 5 | **2.8969** |
| 96 | 5 | **3.0792** |
| 128 | 10 | **3.3602** |
| 192 | 10 | **3.6281** |
| 256 | 10 | **3.8934** |
| 512 | 10 | **4.6018** |
| 1,024 | 10 | **4.9498** |
| 2,048 | 10 | **5.3583** |
| 4,096 | 10 | **5.9167** |
| 8,192 | 10 | **6.2606** |

> Rule of thumb: **avg hops ≈ 0.5 · log2(N)**. For example, \(N=8192\Rightarrow 0.5·13=6.5\). Our measured **6.26** is close (finite sample; hashed keys; finger rounding).

---

## Largest network we handled

- **8,192 peers**, **10 requests/peer** finished with `Average hops: 6.2606`. This is the largest we exercised in the screenshots provided.

---

## How to reproduce the screenshots

```bash
# Small
gleam run -- 1 5
gleam run -- 2 5
gleam run -- 3 5
gleam run -- 4 5

# Medium
gleam run -- 24 5
gleam run -- 32 5
gleam run -- 64 5
gleam run -- 128 10

# Large
gleam run -- 512 10
gleam run -- 1024 10
gleam run -- 2048 10
gleam run -- 4096 10
gleam run -- 8192 10
```

---

## Folder layout & dependencies

- Single source file: `src/p2p.gleam`
- Tests: `test/p2p_test.gleam` (unit + integration smoke tests)
- Packages: `gleam_stdlib`, `gleam_erlang`, **`gleam_otp`** (actors), `gleeunit` for tests, and `argv` for CLI parsing.


