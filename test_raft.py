import unittest

from raft import Entry, RaftNode, Role


class Cluster:
    """In-process cluster with a deterministic, synchronous transport."""

    def __init__(self, size: int = 3):
        self.ids = [f"n{i}" for i in range(size)]
        self.nodes = {}
        for node_id in self.ids:
            peers = [p for p in self.ids if p != node_id]
            self.nodes[node_id] = RaftNode(node_id, peers, self._send)
        self.down: set[str] = set()

    def _send(self, peer: str, message: dict):
        if peer in self.down:
            return None
        target = self.nodes[peer]
        reply = target.handle(message, sender=message.get("candidate") or message.get("leader") or "")
        return reply

    def elect(self, candidate: str) -> None:
        self.nodes[candidate].start_election()


class RaftTest(unittest.TestCase):
    def setUp(self):
        self.cluster = Cluster(3)

    def test_single_node_wins_election(self):
        self.cluster.elect("n0")
        leader = self.cluster.nodes["n0"]
        self.assertIs(leader.role, Role.LEADER)
        self.assertEqual(leader.current_term, 1)
        for peer in ("n1", "n2"):
            self.assertIs(self.cluster.nodes[peer].role, Role.FOLLOWER)
            self.assertEqual(self.cluster.nodes[peer].leader_id, "n0")

    def test_split_vote_then_majority(self):
        self.cluster.nodes["n1"].start_election()
        self.cluster.nodes["n2"].start_election()
        self.cluster.elect("n0")
        self.assertIs(self.cluster.nodes["n0"].role, Role.LEADER)

    def test_leader_replicates_to_followers(self):
        self.cluster.elect("n0")
        leader = self.cluster.nodes["n0"]
        self.assertTrue(leader.client_append("set x=1"))
        for node in self.cluster.nodes.values():
            self.assertEqual([e.command for e in node.log], ["set x=1"])
            self.assertEqual(node.commit_index, 1)
            self.assertEqual(node.applied, ["set x=1"])

    def test_follower_rejects_vote_for_stale_log(self):
        self.cluster.elect("n0")
        leader = self.cluster.nodes["n0"]
        leader.client_append("a")
        leader.client_append("b")
        # n2 has the full log; a stale candidate must not win its vote
        stale = self.cluster.nodes["n1"]
        stale.log = []
        stale.current_term += 1
        stale.start_election()
        self.assertIsNot(stale.role, Role.LEADER)

    def test_log_conflict_truncated_by_leader(self):
        self.cluster.elect("n0")
        leader = self.cluster.nodes["n0"]
        follower = self.cluster.nodes["n1"]
        follower.log.append(Entry(term=99, command="bogus"))
        leader.client_append("real")
        self.assertEqual([e.command for e in follower.log], ["real"])

    def test_non_leader_cannot_append(self):
        self.assertFalse(self.cluster.nodes["n1"].client_append("x"))

    def test_unreachable_follower_does_not_block_commit(self):
        self.cluster.down.add("n2")
        self.cluster.elect("n0")
        leader = self.cluster.nodes["n0"]
        self.assertTrue(leader.client_append("only-majority"))
        self.assertEqual(leader.commit_index, 1)
        self.assertEqual(self.cluster.nodes["n1"].applied, ["only-majority"])

    def test_higher_term_message_demotes_leader(self):
        self.cluster.elect("n0")
        leader = self.cluster.nodes["n0"]
        leader.handle({"type": "AppendEntries", "term": 7, "leader": "n2",
                       "prev_log_index": 0, "prev_log_term": 0, "entries": [],
                       "leader_commit": 0}, sender="n2")
        self.assertIs(leader.role, Role.FOLLOWER)
        self.assertEqual(leader.current_term, 7)


if __name__ == "__main__":
    unittest.main()
