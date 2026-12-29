"""A compact, deterministic Raft implementation (leader election + log replication).

This module implements the core Raft state machine described in
"Raft: In Search of an Understandable Consensus Algorithm" (Ongaro & Ousterhout).

Scope: elections, heartbeats, log replication, commit index advancement and
membership of a fixed cluster. Snapshots and dynamic membership are out of scope.

The transport is injected as a ``send(peer, message) -> dict | None`` callable so
the whole cluster can be tested in a single process without sockets or sleeps.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Callable, Optional


class Role(Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class Entry:
    term: int
    command: str


@dataclass
class RaftNode:
    """One Raft server.

    ``peers`` are the ids of the other servers. ``send`` delivers a message and
    returns the reply (or None when the peer is unreachable), which lets tests
    drive the cluster deterministically.
    """

    node_id: str
    peers: list[str]
    send: Callable[[str, dict], Optional[dict]]
    current_term: int = 0
    voted_for: Optional[str] = None
    log: list[Entry] = field(default_factory=list)
    commit_index: int = 0
    last_applied: int = 0
    role: Role = Role.FOLLOWER
    leader_id: Optional[str] = None
    votes: set[str] = field(default_factory=set)
    # leader bookkeeping
    next_index: dict[str, int] = field(default_factory=dict)
    match_index: dict[str, int] = field(default_factory=dict)
    applied: list[str] = field(default_factory=list)

    # ------------------------------------------------------------------ helpers
    @property
    def last_log_index(self) -> int:
        return len(self.log)

    @property
    def last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def _last_index(self) -> int:
        return self.last_log_index

    def _term_at(self, index: int) -> int:
        """Term of the entry at 1-based ``index``; 0 for the empty prefix."""
        if index <= 0:
            return 0
        return self.log[index - 1].term

    def _apply_committed(self) -> None:
        while self.last_applied < self.commit_index:
            self.applied.append(self.log[self.last_applied].command)
            self.last_applied += 1

    # ------------------------------------------------------------- role changes
    def _become_follower(self, term: int, leader_id: Optional[str] = None) -> None:
        self.current_term = term
        self.role = Role.FOLLOWER
        self.voted_for = None
        self.leader_id = leader_id

    def _become_leader(self) -> None:
        self.role = Role.LEADER
        self.leader_id = self.node_id
        self.next_index = {p: self._last_index() + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}

    # ------------------------------------------------------------------- driving
    def start_election(self) -> None:
        """Begin a new term and request votes from every peer."""
        self.current_term += 1
        self.role = Role.CANDIDATE
        self.voted_for = self.node_id
        self.votes = {self.node_id}
        self.leader_id = None
        request = {
            "type": "RequestVote",
            "term": self.current_term,
            "candidate": self.node_id,
            "last_log_index": self._last_index(),
            "last_log_term": self.last_log_term,
        }
        for peer in self.peers:
            reply = self.send(peer, dict(request))
            if reply:
                self.handle(reply, sender=peer)
        self._maybe_win()

    def _maybe_win(self) -> None:
        if self.role is Role.CANDIDATE and len(self.votes) * 2 > len(self.peers) + 1:
            self._become_leader()
            self.broadcast_append()

    def broadcast_append(self) -> None:
        if self.role is not Role.LEADER:
            return
        for peer in self.peers:
            prev_index = self.next_index[peer] - 1
            message = {
                "type": "AppendEntries",
                "term": self.current_term,
                "leader": self.node_id,
                "prev_log_index": prev_index,
                "prev_log_term": self._term_at(prev_index),
                "entries": self.log[prev_index:],
                "leader_commit": self.commit_index,
            }
            reply = self.send(peer, message)
            if reply:
                self.handle(reply, sender=peer)

    def client_append(self, command: str) -> bool:
        """Append a command as leader. Returns False if this node is not leader."""
        if self.role is not Role.LEADER:
            return False
        self.log.append(Entry(term=self.current_term, command=command))
        self.match_index[self.node_id] = self._last_index()
        self.broadcast_append()
        return True

    # -------------------------------------------------------------- message loop
    def handle(self, message: dict, sender: str) -> Optional[dict]:
        """Handle an incoming message and return a reply when one is required."""
        kind = message["type"]
        term = message["term"]

        if term > self.current_term:
            self._become_follower(term, message.get("leader"))

        if kind == "RequestVote":
            return self._handle_request_vote(message)
        if kind == "RequestVoteReply":
            self._handle_request_vote_reply(message, sender)
            return None
        if kind == "AppendEntries":
            return self._handle_append_entries(message)
        if kind == "AppendEntriesReply":
            self._handle_append_reply(message, sender)
            return None
        raise ValueError(f"unknown message type: {kind}")

    def _handle_request_vote(self, message: dict) -> dict:
        reply = {"type": "RequestVoteReply", "term": self.current_term,
                 "vote_granted": False}
        if message["term"] < self.current_term:
            return reply
        up_to_date = (message["last_log_term"], message["last_log_index"]) >= (
            self.last_log_term, self._last_index())
        if self.voted_for in (None, message["candidate"]) and up_to_date:
            self.voted_for = message["candidate"]
            reply["vote_granted"] = True
        return reply

    def _handle_request_vote_reply(self, message: dict, sender: str) -> None:
        if self.role is not Role.CANDIDATE or message["term"] != self.current_term:
            return
        if message.get("vote_granted"):
            self.votes.add(sender)
            self._maybe_win()

    def _handle_append_entries(self, message: dict) -> dict:
        if message["term"] < self.current_term:
            return {"type": "AppendEntriesReply", "term": self.current_term,
                    "success": False, "match_index": self._last_index()}

        self._become_follower(message["term"], message["leader"])
        reply = {"type": "AppendEntriesReply", "term": self.current_term,
                 "success": False, "match_index": self._last_index()}

        prev_index = message["prev_log_index"]
        if prev_index > self._last_index() or self._term_at(prev_index) != message["prev_log_term"]:
            # tell the leader where to retry
            reply["match_index"] = max(0, min(prev_index, self._last_index()) - 1)
            return reply

        entries: list[Entry] = message["entries"]
        for offset, entry in enumerate(entries):
            index = prev_index + offset + 1
            if index <= self._last_index():
                if self._term_at(index) != entry.term:
                    del self.log[index - 1:]
                    self.log.append(entry)
            else:
                self.log.append(entry)

        if message["leader_commit"] > self.commit_index:
            self.commit_index = min(message["leader_commit"], self._last_index())
            self._apply_committed()

        reply["success"] = True
        reply["match_index"] = self._last_index()
        return reply

    def _handle_append_reply(self, message: dict, sender: str) -> None:
        if self.role is not Role.LEADER or message["term"] != self.current_term:
            return
        if message["success"]:
            self.match_index[sender] = message["match_index"]
            self.next_index[sender] = message["match_index"] + 1
            self._advance_commit()
        else:
            self.next_index[sender] = max(1, self.next_index[sender] - 1)

    def _advance_commit(self) -> None:
        """Commit the highest index replicated on a majority in the current term."""
        for index in range(self._last_index(), self.commit_index, -1):
            if self._term_at(index) != self.current_term:
                continue
            replicated = 1 + sum(1 for p in self.peers if self.match_index.get(p, 0) >= index)
            if replicated * 2 > len(self.peers) + 1:
                self.commit_index = index
                self._apply_committed()
                self._broadcast_heartbeat()
                return

    def _broadcast_heartbeat(self) -> None:
        """Announce the current commit index without carrying new entries."""
        if self.role is not Role.LEADER:
            return
        for peer in self.peers:
            prev_index = self.next_index[peer] - 1
            self.send(peer, {
                "type": "AppendEntries",
                "term": self.current_term,
                "leader": self.node_id,
                "prev_log_index": prev_index,
                "prev_log_term": self._term_at(prev_index),
                "entries": [],
                "leader_commit": self.commit_index,
            })
