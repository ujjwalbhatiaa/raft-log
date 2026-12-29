# raft-log

A small, dependency-free implementation of the Raft consensus protocol in Python: leader election, log replication, conflict resolution and commit-index advancement, with the whole cluster running deterministically in a single process.

This exists to make Raft readable end to end. The protocol logic is one file (`raft.py`, about 230 lines) and the transport is a function you pass in, so a three-node cluster can be driven through an election and a log write in microseconds, with no sockets and no sleeps.

## What it implements

- **Leader election.** Terms, one vote per server per term, and the "up-to-date log" rule that stops a server with a stale log from winning.
- **Log replication.** `AppendEntries` with `prev_log_index`/`prev_log_term` consistency checks, truncation of conflicting suffixes, and the leader's `next_index` backtracking when a follower rejects a probe.
- **Commit index.** A leader commits the highest index replicated on a majority **in its own term**, then applies it and tells the followers the new commit index in the same round.
- **Demotion.** Any message with a higher term immediately turns a leader back into a follower.

Out of scope on purpose: snapshots, dynamic membership, persistence, and real networking. Those are the parts that make a production implementation large; the protocol core here is the part worth reading.

## Quickstart

```python
from raft import RaftNode, Role

nodes = {}
def send(peer, message):
    reply = nodes[peer].handle(message, sender=message.get("candidate") or message.get("leader"))
    return reply

for node_id in ("n0", "n1", "n2"):
    nodes[node_id] = RaftNode(node_id, [p for p in ("n0", "n1", "n2") if p != node_id], send)

nodes["n0"].start_election()
assert nodes["n0"].role is Role.LEADER

nodes["n0"].client_append("set x=1")
for node in nodes.values():
    assert node.applied == ["set x=1"]
```

## Tests

```bash
python3 -m pytest -q test_raft.py
# 8 passed
```

The suite covers:

| Test | What it pins down |
| --- | --- |
| `test_single_node_wins_election` | a majority of votes makes a leader, followers learn the leader id |
| `test_split_vote_then_majority` | overlapping candidacies resolve to one leader |
| `test_leader_replicates_to_followers` | a write reaches every log and is applied once committed |
| `test_follower_rejects_vote_for_stale_log` | the log-completeness vote rule |
| `test_log_conflict_truncated_by_leader` | a divergent follower suffix is replaced, not merged |
| `test_non_leader_cannot_append` | clients cannot write through a follower |
| `test_unreachable_follower_does_not_block_commit` | a majority still commits when one node is down |
| `test_higher_term_message_demotes_leader` | stale leaders step down on a higher term |

## Design notes

The interesting decisions are all about making the protocol observable:

- **Transport injection.** `RaftNode.send(peer, message)` returns the peer's reply or `None`. A test can therefore drop messages by returning `None`, and a real deployment can plug in gRPC without touching the protocol.
- **Explicit reply terms.** Every reply carries the responder's term *after* it has processed the incoming term. Getting this wrong is the classic bug where a leader ignores a successful replication because the follower answered with its pre-update term.
- **Commit is a majority of the current term.** A leader only advances `commit_index` for an index whose entry is from its own term, which is what makes the Raft safety argument hold across leader changes.
- **One heartbeat after commit.** Committing locally is not enough; the new `commit_index` has to reach the followers, so the leader sends an empty `AppendEntries` immediately after it commits.

## Reference

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, USENIX ATC 2014.
