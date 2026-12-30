from collections import deque
from collections.abc import Mapping
from enum import Enum, auto

from graphon.runtime.runtime_state import GraphProtocol

from .ids import EdgeID, NodeID


class _EdgeDecision(Enum):
    TAKEN = auto()
    SKIPPED = auto()


class _ResponseReachability:
    """Reachability through nonblocking edges and one frame's consumed events.

    Each node becomes reachable once, so shared suffixes never expand into
    separate complete paths. The frame remembers first decisions even when their
    sources are not yet reachable; this cache only reads those decisions. A
    blocking edge skipped before it is taken remains rejected. Live edge states
    are deliberately ignored: the engine may be ahead of the event consumer.
    """

    def __init__(
        self,
        graph: GraphProtocol,
        response_node_id: NodeID,
        blocking_edge_ids: set[EdgeID],
        first_edge_decisions: Mapping[EdgeID, _EdgeDecision],
        writer_ids: set[str],
    ) -> None:
        self._graph = graph
        self._response_node_id = response_node_id
        self._blocking_edge_ids = blocking_edge_ids
        # The frame owns and updates this map; each response only reads it.
        self._first_edge_decisions = first_edge_decisions
        self._pending_writer_ids = self._find_pending_writer_ids(writer_ids)
        self._reachable_node_ids: set[NodeID] = set()
        self._add_reachable_nodes(NodeID(graph.root_node.id))

    def _find_pending_writer_ids(self, writer_ids: set[str]) -> set[str]:
        """Find writers on any path from the active root to this response."""
        if not writer_ids:
            return set()
        # A parallel path may reach the response before another path commits.
        # Only follow predecessors reachable from this root, never inactive roots.
        root_node_id = self._graph.root_node.id
        predecessor_ids: dict[str, list[str]] = {root_node_id: []}
        node_ids_to_visit = [root_node_id]
        while node_ids_to_visit:
            node_id = node_ids_to_visit.pop()
            if node_id == self._response_node_id:
                continue
            for edge in self._graph.get_outgoing_edges(node_id):
                if edge.head not in predecessor_ids:
                    predecessor_ids[edge.head] = []
                    node_ids_to_visit.append(edge.head)
                predecessor_ids[edge.head].append(node_id)

        # Pop each list once so shared paths never expand into separate walks.
        node_ids_to_visit = predecessor_ids.pop(self._response_node_id, [])
        pending_writer_ids: set[str] = set()
        while node_ids_to_visit:
            node_id = node_ids_to_visit.pop()
            if node_id in writer_ids:
                pending_writer_ids.add(node_id)
            node_ids_to_visit.extend(predecessor_ids.pop(node_id, ()))

        for edge_id in self._first_edge_decisions:
            if edge := self._graph.edges.get(edge_id):
                pending_writer_ids.discard(edge.tail)
        return pending_writer_ids

    def is_ready(self) -> bool:
        return (
            not self._pending_writer_ids
            and self._response_node_id in self._reachable_node_ids
        )

    def advance_from_edge(self, edge_id: EdgeID) -> bool:
        edge = self._graph.edges.get(edge_id)
        if edge is not None:
            # Traversal follows the committed write or propagates its skip.
            self._pending_writer_ids.discard(edge.tail)
            if (
                NodeID(edge.tail) in self._reachable_node_ids
                and self._first_edge_decisions.get(edge_id) is _EdgeDecision.TAKEN
            ):
                self._add_reachable_nodes(NodeID(edge.head))
        return self.is_ready()

    def _add_reachable_nodes(self, node_id: NodeID) -> None:
        if node_id in self._reachable_node_ids:
            return
        self._reachable_node_ids.add(node_id)
        pending_node_ids = deque([node_id])
        while pending_node_ids:
            current_node_id = pending_node_ids.popleft()
            if current_node_id == self._response_node_id:
                continue
            for edge in self._graph.get_outgoing_edges(current_node_id):
                edge_id = EdgeID(edge.id)
                if (
                    edge_id in self._blocking_edge_ids
                    and self._first_edge_decisions.get(edge_id)
                    is not _EdgeDecision.TAKEN
                ):
                    continue
                target_node_id = NodeID(edge.head)
                if target_node_id not in self._reachable_node_ids:
                    self._reachable_node_ids.add(target_node_id)
                    pending_node_ids.append(target_node_id)
