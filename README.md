<div align="center">

<img src="assets/hero.svg" alt="Fault-tolerant Pub/Sub: publisher, Raft leader, followers, subscriber" width="100%"/>

<br/>

# fault-tolerant-pubsub

**A distributed publish/subscribe system, replicated with Raft and resilient to network crashes.**

<br/>

![Java](https://img.shields.io/badge/Java-21-2b2b2b?style=flat-square&logo=openjdk&logoColor=white)
![Build](https://img.shields.io/badge/build-Maven-6b9bf0?style=flat-square&logo=apachemaven&logoColor=white)
![Consensus](https://img.shields.io/badge/consensus-Raft-2b2b2b?style=flat-square)
![Delivery](https://img.shields.io/badge/delivery-at--least--once-6b9bf0?style=flat-square)
![Docker](https://img.shields.io/badge/docker-compose-2b2b2b?style=flat-square&logo=docker&logoColor=white)
![Polimi](https://img.shields.io/badge/Politecnico%20di%20Milano-Distributed%20Systems-6b9bf0?style=flat-square)

[Overview](#overview) ·
[Architecture](#architecture) ·
[Raft](#raft-leader-election-and-replication) ·
[Durability](#durability-and-delivery-guarantees) ·
[Bridges](#connecting-clusters-with-bridges) ·
[Quick start](#quick-start) ·
[Chaos testing](#chaos-testing-with-tc-netem) ·
[Tests](#automated-tests) ·
[Known limits](#known-limits-and-roadmap) ·
[Contributing](#contributing) ·
[Authors](#authors) ·
[License](#license)

</div>

---

## Overview

`fault-tolerant-pubsub` is a publish/subscribe message broker written in Java, designed to **keep working when nodes die, the network partitions, or clients disappear**.

Multiple brokers form a **Raft cluster**: a leader receives client operations (`SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`), replicates them in its log, waits for a majority, and only then applies them. If the leader crashes, the followers elect a new one. Clients are **automatically redirected** to the current leader and **reconnect on their own**.

| | |
|---|---|
| 🗳️ **Raft Consensus** | Leader election, log replication, majority commit, `InstallSnapshot` for lagging followers. |
| 📬 **At-least-once delivery** | Every forwarded message is tracked by an `AckTracker` and resent until an ACK is received. |
| 💾 **Write-Ahead Log + Snapshot** | State can be reconstructed after a crash; atomic snapshot is taken when the WAL exceeds 5 MB. |
| 🔔 **Durable subscriptions** | The subscriber can go offline: messages are buffered to disk and delivered upon reconnection. |
| ♻️ **Deduplication** | Caffeine cache (10,000 entries, 2 min TTL) to ignore duplicates caused by retries. |
| 🧭 **Leader redirect** | A follower responds with `REDIRECT_TO_LEADER`; the client automatically moves. |
| 🌉 **Cluster bridges** | Two independent Raft clusters can exchange messages; the bridge reconnects to the new leader after a failover. |
| ⏱️ **Unsubscribe grace window** | A message published before an unsubscribe but delayed on the way can still be delivered for 30s. |
| 🧪 **Fault injection** | Built-in `crash()` / `resurrect()` + network testing with `tc netem` on Docker. |

---

## Architecture

```mermaid
flowchart LR
    subgraph Clients
        P["Publisher<br/>(Client)"]
        S["Subscriber<br/>(Client, durable)"]
    end

    subgraph Cluster["Raft Cluster"]
        direction TB
        L["broker1<br/><b>LEADER</b>"]
        F2["broker2<br/>FOLLOWER"]
        F3["broker3<br/>FOLLOWER"]
        L -- "AppendEntry" --> F2
        L -- "AppendEntry" --> F3
        F2 -. "heartbeat" .- F3
    end

    P -- "PUBLISH" --> L
    L -- "PUBLISH" --> S
    S -. "SUBSCRIBE / ACK" .-> L
```

### Inside a broker

Each `Broker` is composed of a few components with clear responsibilities:

```mermaid
flowchart TB
    CH["ClientHandler / BrokerHandler<br/><sub>reader + writer loop per connection</sub>"]
    B["Broker<br/><sub>stateLock · WAL · scheduler</sub>"]
    ST["BrokerState<br/><sub>Solo · Follower · Candidate · Leader</sub>"]
    R["Raft<br/><sub>term · log · commitIndex · elections</sub>"]
    PR["PubSubRouter<br/><sub>subscribe · publish · forward</sub>"]
    T["TopicSubscribersTable"]
    A["AckTracker"]
    O["OfflineMessageStore"]
    W["WriteAheadLog"]

    CH --> B --> ST
    ST --> R
    ST --> PR
    PR --> T
    PR --> A
    PR --> O
    B --> W
```

| Component | Responsibility |
|---|---|
| **`ConnectionHandler`** | One TCP connection = one reader loop + one writer loop with an outbound queue. `ClientHandler` and `BrokerHandler` specialize in registration. |
| **`ConnectionRegistry`** | Tracks who is connected. For clients, disconnection does **not** delete the record (needed for durable subscriptions); for brokers, it does. |
| **`BrokerState`** | *(State pattern)* `SoloState`, `FollowerState`, `CandidateState`, and `LeaderState` decide what to do with each incoming message. |
| **`Raft`** | Term, `votedFor`, in-memory log, `commitIndex`/`lastApplied`, `nextIndex`/`matchIndex` for followers, snapshot logic. |
| **`PubSubRouter`** | Pub/Sub logic: deduplication, table updates, forwarding to clients and interested brokers. |
| **`TopicSubscribersTable`** | `topic → {local clients, interested brokers + next hop}` and index of durable subscriptions. |
| **`AckTracker`** | Messages sent but not yet acknowledged, with a timestamp for retries. |
| **`OfflineMessageStore`** | One JSON file per client, written atomically (`.tmp` + `ATOMIC_MOVE`). |
| **`WriteAheadLog`** | Append-only log + atomic snapshot + `RaftMetadata` (`currentTerm`, `votedFor`, …). |

### `PUBLISH` Flow

```mermaid
sequenceDiagram
    autonumber
    participant P as Publisher
    participant L as Leader
    participant F as Followers
    participant S as Subscriber

    P->>L: PUBLISH(topic, payload)
    L->>L: append to Raft log
    L->>F: APPEND_ENTRY
    F-->>L: APPEND_ENTRY_ACK
    Note over L: majority reached → commit
    L->>F: COMMIT_ENTRY
    L->>L: dispatch → PubSubRouter
    L->>S: PUBLISH
    S-->>L: ACK
    L-->>P: ACK
    Note over L,S: if ACK does not arrive within 5s, the retry scheduler resends
```

---

## Raft: leader election and replication

Each broker is a state machine. A node starts as `SOLO` and can either **create** a cluster (becomes `LEADER` at term 1) or **join** an existing one (becomes `FOLLOWER`).

```mermaid
stateDiagram-v2
    [*] --> SOLO
    SOLO --> LEADER: createCluster()
    SOLO --> FOLLOWER: JOIN_CLUSTER_ACK
    FOLLOWER --> CANDIDATE: election timeout (6–12 s)
    CANDIDATE --> LEADER: majority of votes
    CANDIDATE --> CANDIDATE: timeout, new term
    CANDIDATE --> FOLLOWER: legitimate leader / higher term
    LEADER --> FOLLOWER: sees a higher term
    LEADER --> SOLO: crash()
    FOLLOWER --> SOLO: crash()
```

### Failover, step by step

<div align="center">
<img src="assets/failover.svg" alt="Leader failover animation: isolation, election, recovery" width="100%"/>
</div>

1. **Steady state.** The leader sends heartbeats and `APPEND_ENTRY` every 3s; followers reset their election timers.
2. **Isolation.** The leader loses its network connection. Followers stop hearing from it; the isolated leader *still believes it is the leader* (old term).
3. **Election.** The randomized timer (6–12s) of the first follower expires: it increments the term, votes for itself, and sends `REQUEST_VOTE`. With 2 out of 3 votes, it becomes the new leader.
4. **Recovery.** Once the network is restored, the old leader receives an `APPEND_ENTRY` with a higher term, **steps down**, aligns with the new leader's log, and if too far behind, receives an `INSTALL_SNAPSHOT`.

> [!NOTE]
> Heartbeats separate *"this connection is alive"* from *"I am the leader"* (`leaderHeartbeat` flag). `LeaderState` handles `APPEND_ENTRY`, so an old leader steps down when it meets a higher term.

### Protocol messages

| Category | Messages |
|---|---|
| **Client ↔ Broker** | `PUBLISH`, `SUBSCRIBE` (`durable` flag), `UNSUBSCRIBE`, `ACK`, `HEARTBEAT`, `REDIRECT_TO_LEADER` |
| **Broker-to-Broker Routing** | `BROKER_PUBLISH`, `BROKER_SUBSCRIBE`, `BROKER_UNSUBSCRIBE`, `BROKER_HELLO` |
| **Cluster bridges** | `LEADER_LOOKUP` (finds the other cluster's leader), `BRIDGE_INFO` (replicates the known members of the other cluster) |
| **Raft** | `REQUEST_VOTE`, `REQUEST_VOTE_ACK`, `APPEND_ENTRY`, `APPEND_ENTRY_ACK`, `COMMIT_ENTRY`, `INSTALL_SNAPSHOT`, `INSTALL_SNAPSHOT_ACK` |
| **Membership** | `JOIN_CLUSTER`, `JOIN_CLUSTER_ACK` |
| **Internal (WAL/snapshot)** | `SNAPSHOT_PENDING_DELIVERY` |

Messages are serialized into JSON using Jackson; the message type is carried in the `type` property (`@JsonTypeInfo` / `@JsonSubTypes` on `Message`). A message ID is formatted as `senderId:sequenceNumber:timestamp`, ensuring a client restarting from 0 does not generate collisions.

---

## Durability and delivery guarantees

### At-least-once

```mermaid
flowchart LR
    A["Broker forwards<br/>PUBLISH"] --> B["AckTracker<br/>trackDelivery()"]
    B --> C{"ACK within 5s?"}
    C -- yes --> D["handleAck()<br/>removed from tracker"]
    C -- no --> E["retry scheduler<br/>(every 2s)"]
    E --> A
```

The same pattern applies on the client side: `publish`, `subscribe`, and `unsubscribe` are placed into `pendingMessages` and resent until the broker responds with an `ACK`.
**At-least-once means possible duplicates**: the deduplication cache filters them between brokers, but client applications should still be idempotent.

Retries are sent in their original order. A new subscribe or unsubscribe replaces any older pending one for the same topic, so a late `SUBSCRIBE` retry cannot undo an `UNSUBSCRIBE`.

### Unsubscribe grace window

A message can be published **before** a client unsubscribes but reach its broker **after**. Brokers and clients use the same rule. The message is still delivered only if:

- it was published **more than 500 ms before** the unsubscribe (a safety margin for clock differences), and
- it arrives **within 30s** of the unsubscribe.

| Situation | Result |
|---|---|
| Published 2s before the unsubscribe, arrives 5s after it | Delivered |
| Published 2s before the unsubscribe, arrives 40s after it | Dropped |
| Published 0.2s before the unsubscribe, arrives after it | Dropped (inside the safety margin) |
| Published after the unsubscribe | Dropped |

- The client must still be connected: these messages are not saved for offline clients.
- Unsubscribe times are kept on followers and rebuilt from the WAL, so the rule survives a leader change or a restart. Subscribing again clears them.
- When the last local subscriber leaves, other brokers keep sending that topic for 30s, so delayed messages can still arrive.

### Write-Ahead Log and Snapshot

- Every "state-changing" message is appended to the WAL (with a `flush`) **before** being processed; heartbeats and Raft traffic are excluded.
- On restart, `recoverState()` reads the WAL and rebuilds subscriptions, durable flags, broker routes, known bridges, recent unsubscribe times, and pending messages awaiting an ACK.
- When it exceeds **5 MB**, the broker writes an **atomic snapshot** (`.tmp` + `ATOMIC_MOVE`) containing the subscriptions, the known bridges and `PendingDeliveryMessage`s, saves the `RaftMetadata`, and clears log payloads from RAM.
- `crash()` closes the WAL: later writes fail instead of being saved. `resurrect()` reopens it without losing its content.
- A corrupted log line (e.g., crash mid-write) is skipped and does not block recovery.
- `RaftMetadata` persists `currentTerm` and `votedFor`: without this, a restarted node might vote twice in the same term.

### Durable subscriptions

```mermaid
sequenceDiagram
    participant S as Subscriber (durable)
    participant B as Broker
    participant O as OfflineMessageStore
    participant P as Publisher

    S->>B: SUBSCRIBE(topic, durable=true)
    Note over S: subscriber goes offline
    P->>B: PUBLISH(topic)
    B->>O: enqueue(clientId, msg) — to disk
    Note over S: subscriber comes back online
    S->>B: connect + re-SUBSCRIBE
    B->>O: drain(clientId)
    B->>S: backlog delivered
    B->>B: reset retry timer
    S-->>B: ACK
```

A **non-durable** subscription is removed upon disconnection, and any missed messages are not buffered.

---

## Connecting clusters with bridges

A **bridge** connects the leaders of two different Raft clusters. It carries only pub/sub traffic: each cluster keeps its own leader, term and log.

```mermaid
flowchart LR
    subgraph A["Cluster A"]
        A1["LEADER"]
        A2["FOLLOWER"]
        A3["FOLLOWER"]
        A1 --- A2
        A1 --- A3
    end
    subgraph B["Cluster B"]
        B1["LEADER"]
        B2["FOLLOWER"]
        B3["FOLLOWER"]
        B1 --- B2
        B1 --- B3
    end
    A1 <== "bridge: topics and messages" ==> B1
```

- **Separate clusters.** `BROKER_HELLO` and heartbeats carry the `clusterId`. Raft messages arriving over a bridge are dropped, so one cluster cannot change the other's leader.
- **Leader to leader.** In the interactive launcher, only a leader can run `bridge`. If the bridge reaches a follower, that follower redirects the caller to its leader.
- **Shared knowledge.** The leader replicates the other cluster's members with `BRIDGE_INFO`, so a new leader or a restarted broker knows whom to contact.
- **Automatic reconnection.** If a leader crashes, the bridge is rebuilt between the current leaders. Only the cluster with the lower `clusterId` dials, which avoids two connections at once. It tries every 2s for 30 attempts, then every 30s until it succeeds.
- **Several clusters.** A cluster can have bridges to more than one cluster, and each one reconnects on its own.

To create a bridge, see [Interactive launcher](#interactive-launcher).

---

## Project structure

```text
src/main/java/it/polimi/pubsub/
├── Main.java                       # Broker CLI entry point
├── broker/
│   ├── Broker.java                 # Orchestrator: WAL, scheduler, TCP listener, snapshot
│   ├── BrokerState.java            # State pattern interface
│   ├── components/
│   │   ├── ConnectionHandler.java  # Reader/writer loop (abstract)
│   │   ├── ClientHandler.java
│   │   ├── BrokerHandler.java      # Includes BROKER_HELLO handshake
│   │   ├── ConnectionRegistry.java
│   │   ├── PubSubRouter.java
│   │   ├── TopicSubscribersTable.java
│   │   ├── AckTracker.java · PendingMessage.java
│   │   ├── OfflineMessageStore.java
│   │   ├── BrokerAddress.java · BrokerRole.java · ClientStatus.java
│   ├── raft/Raft.java              # Consensus: elections, replication, snapshot
│   ├── states/                     # Solo · Follower · Candidate · Leader
│   └── storage/                    # WriteAheadLog · LogEntry · RaftMetadata
├── client/
│   ├── Client.java                 # Publisher + Subscriber, auto-reconnect
│   ├── Publisher.java · Subscriber.java
│   └── ClientPendingMessage.java
├── demos/                          # InteractiveLauncher · AutomatedClient
├── messages/                       # Message and client messages
│   └── brokerMessages/             # Broker-to-Broker and Raft messages
├── network/                        # TcpConnection · MessageSerializer
└── utils/                          # ConsoleAppender
```

---

## Quick start

### Requirements

- JDK **21**
- Maven 3.9+
- Docker + Docker Compose (for the test cluster)

### Build

```bash
mvn clean package
```

The `maven-shade-plugin` produces an executable jar with `it.polimi.pubsub.Main` as the main class.

### Start a broker

```text
java -cp app.jar it.polimi.pubsub.Main \
     <brokerId> <brokerPort> <clientPort> <walPath> <offlineDir> \
     [create | join <peerHost> <peerBrokerPort>]
```

| Argument | Meaning |
|---|---|
| `brokerId` | Unique identifier of the broker (e.g. `broker1`) |
| `brokerPort` | Port for **broker-to-broker** traffic (Raft, routing) |
| `clientPort` | Port for **clients** |
| `walPath` | Write-Ahead Log file path |
| `offlineDir` | Directory for the offline message buffer |
| `create` | Creates a new cluster; the broker becomes leader at term 1 |
| `join host port` | Joins an existing cluster by contacting a peer |

By default, the leader advertises the first private IPv4 address of the machine. `-Dbroker.advertisedHost=<ip>`, placed before `-cp`, changes it.

### Interactive launcher

Starts a broker, a publisher or a subscriber from the terminal:

```bash
java -cp target/fault-tolerant-pubsub-1.0-SNAPSHOT.jar it.polimi.pubsub.demos.InteractiveLauncher
```

| Broker command | Meaning |
|---|---|
| `create` | Creates a new cluster |
| `join <ip> <brokerPort>` | Joins an existing cluster |
| `bridge <ip> <brokerPort>` | Connects this cluster to another one (leader only) |
| `crash` | Simulates a crash |
| `resurrect <ip> <brokerPort>` | Brings the broker back and rejoins through a peer |

Example with two clusters on one machine: run `create` on `a1` (broker port `8090`) and on `b1` (broker port `8093`), then on `a1` run:

```text
bridge localhost 8093
```

### Three-node cluster with Docker

```bash
mvn clean package
docker compose up --build
```

| Broker | Initial Role | Client port (host) | Broker port (internal) |
|---|---|---|---|
| `broker1` | creates cluster → **LEADER** | `8080` | `8090` |
| `broker2` | `join broker1 8090` → FOLLOWER | `8081` | `8091` |
| `broker3` | `join broker1 8090` → FOLLOWER | `8082` | `8092` |

### Using the client

```java
Client sub = new Client("sub-1", "localhost", 8080);
sub.enableAutoReconnect(true);
sub.connect();

// durable: survives disconnections, messages are buffered
sub.subscribeDurable("SystemStatus");

Client pub = new Client("pub-1", "localhost", 8081); // even a follower is fine: you will be redirected
pub.connect();
pub.publish("SystemStatus", "hello".getBytes());
```

You do not need to know who the leader is: if contacting a follower, the client receives a `REDIRECT_TO_LEADER`, closes the socket, and reconnects to the leader. If the target does not respond, it falls back to the bootstrap broker.

A client can also receive a list of brokers (`new Client(id, List.of(new Client.Address(host, port), ...))`). If one broker cannot be reached after 3 attempts, it tries the next one.

---

## Chaos testing with `tc netem`

The containers are provided with `NET_ADMIN`, so you can degrade the network of a single broker.

```bash
# isolate broker1 (100% packet loss)
docker exec broker1 tc qdisc replace dev eth0 root netem loss 100%

# restore the network
docker exec broker1 tc qdisc del dev eth0 root
```

The complete scenario can be found in [`EmulationClientTest`](src/test/java/it/polimi/pubsub/demos/EmulationClientTest.java):

| Time | What happens |
|---|---|
| t = 0 | `sub-docker` connects to `broker1` and calls `subscribeDurable("SystemStatus")` |
| t ≈ 1s | **You** isolate `broker1` with `tc` |
| t ≈ 21s | `pub-docker` connects to `broker2` and publishes: the message is replicated with the new leader |
| t ≈ 22s | **You** restore the network |
| t ≈ 37s | `sub-docker` reconnects and receives the buffered messages |

To simulate a "clean" in-process crash, you can also use `Broker.crash()` and `Broker.resurrect(host, port)`.

---

## Automated tests

```bash
mvn clean test
```

On a JDK newer than 21, the mock-based tests may need an extra option:

```bash
mvn clean test -DargLine=-Dnet.bytebuddy.experimental=true
```

| Test | What it checks |
|---|---|
| `BridgeFailoverIntegrationTest` | Bridge redirect to the leader and reconnection after a leader crash (two 3-broker clusters) |
| `ClusterIntegrationTest`, `SnapshotIntegrationTest` | Cluster formation, routing, snapshots and recovery with real brokers |
| `BrokerRecoveryTest` | Recent unsubscribe times are rebuilt after a restart |
| `ClientUnsubscribeTest`, `PubSubRouterTest` | Unsubscribe order and grace window |

The integration tests use local ports, so stop Docker Compose first. The network tests in `scripts/` need Docker, the `docker-compose` command and Bash: `bash scripts/run_all_tests.sh`.

---

## Main parameters

| Parameter | Value | Where |
|---|---|---|
| Heartbeat interval | 3s | `Broker`, `Client` |
| Connection heartbeat timeout | 25s | `Broker` |
| Election timeout | random 6–12s | `Raft` |
| ACK timeout | 5s | `Broker`, `Client` |
| Retry interval | 2s | `Broker`, `Client` |
| Deduplication cache | 10,000 entries / 2 min | `PubSubRouter` |
| Snapshot threshold | 5 MB (checked every 50 msgs) | `Broker` |
| Client reconnect attempts | 30 | `Client` |
| Unsubscribe grace window | 30s | `UnsubscribeMessage` |
| Clock difference margin | 500 ms | `UnsubscribeMessage` |
| Bridge reconnection | every 2s (30 attempts), then every 30s | `Broker` |
| Broker connect timeout | 2s | `Broker` |

> [!TIP]
> Heartbeat (3s) ≪ election timeout (6–12s) is the correct ratio for Raft. If you increase network latency (e.g., nodes in different geographic locations), raise both values accordingly.

---

## Known limits and roadmap

This project started as a university assignment; these are the open issues, ordered by priority.

**Persistence and Recovery**
- [ ] Durable subscriptions for a client that never returns remain in the `TopicSubscribersTable`, and the `AckTracker` can keep waiting for its ACKs indefinitely.
- [ ] Unsubscribe times are not included in snapshots.
- [ ] If the leader crashes during the 30s grace window, other clusters are not told to stop sending that topic. This only causes extra traffic.

**Network and Deployment**
- [ ] Followers redirect clients to the leader address they see inside the cluster. Clients outside that private network (e.g. a PC connecting to a cloud VM) may not be able to reach it.
- [ ] Running `create` again on a restarted broker can create a second cluster with a new `clusterId`. The same can happen when the Docker broker that uses `create` restarts.
- [ ] Redirecting through a follower who doesn't yet know the leader drops the request; the client's own retry has to recover it.
- [ ] Connections have no authentication or encryption: do not expose the ports to the internet.
- [ ] The grace window compares the clocks of different machines, so differences above 500 ms can give the wrong result.

**Bridges**
- [ ] Messages sent to the other cluster while a bridge is down can be lost, and `AckTracker` entries for the lost broker are not removed.
- [ ] In chains of 3+ clusters, routes through a crashed broker may remain.
- [ ] If the leader of the cluster that should dial crashes right after creating the bridge, before `BRIDGE_INFO` is committed, nobody reconnects it.

---

## Contributing

1. Fork the project and create a branch (`git checkout -b fix/leader-append-entry`)
2. Reproduce the issue with `docker compose` + `tc netem`
3. Open a pull request describing the scenario, before/after logs, and observed terms

## Authors

This project was developed and is maintained by:

- **[Alessandro Boglioli](https://github.com/AlessandroBoglioli)**
- **[Riccardo Colombi](https://github.com/Riccardo-Colombi)**
- **[Matteo Galimberti](https://github.com/Galimba03)**

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

Academic project, Politecnico di Milano.

<div align="center">
<sub>built with ☕, Raft consensus, and a trauma-inducing amount of <code>tc netem loss 100%</code> 💥</sub>
</div>