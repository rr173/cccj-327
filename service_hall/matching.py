"""Bipartite matching used to hand out waiting numbers.

Requirement: one dispatch must assign as many waiting visitors as possible.
When several maximum assignments exist, prefer the one made of the visitors
that arrived earlier (queue order).  The function below is a textbook
Kuhn (augmenting path) matching that consumes the left side in queue order.
Because an augmenting path never un-matches a visitor, each visitor is added
whenever a maximum matching containing all previously accepted visitors still
exists.  That yields exactly the lexicographically earliest maximum matching
(earliest queue position wins), which is the tie-break rule we need.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable, Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class MatchingResult:
    ticket_to_window: dict[Hashable, Hashable]
    window_to_ticket: dict[Hashable, Hashable]

    @property
    def size(self) -> int:
        return len(self.ticket_to_window)


def lexicographic_max_matching(
    tickets: Sequence[Hashable],
    windows: Sequence[Hashable],
    can_serve: Callable[[Hashable, Hashable], bool],
) -> MatchingResult:
    """Match ``tickets`` (already in queue order) to ``windows``.

    ``windows`` order is only used to pick a concrete arrangement; any feasible
    arrangement is acceptable.  The matched *set of tickets* is the
    lexicographically earliest among all maximum matchings.
    """
    adjacency: dict[Hashable, list[Hashable]] = {
        t: [w for w in windows if can_serve(t, w)] for t in tickets
    }
    ticket_to_window: dict[Hashable, Hashable] = {}
    window_to_ticket: dict[Hashable, Hashable] = {}

    for ticket in tickets:
        if not adjacency[ticket]:
            continue
        if _augment(
            ticket,
            adjacency,
            ticket_to_window,
            window_to_ticket,
        ):
            continue

    return MatchingResult(
        ticket_to_window=dict(ticket_to_window),
        window_to_ticket=dict(window_to_ticket),
    )


def _augment(
    start: Hashable,
    adjacency: dict[Hashable, list[Hashable]],
    ticket_to_window: dict[Hashable, Hashable],
    window_to_ticket: dict[Hashable, Hashable],
) -> bool:
    """Find one augmenting path starting at ``start``.

    Implemented iteratively so a large hall cannot hit Python's recursion
    limit.  ``reached_via[ticket]`` is the window through which a matched
    ticket was reached; ``parent[ticket]`` is the ticket that reached it.
    """
    reached_via: dict[Hashable, Hashable] = {}
    parent: dict[Hashable, Hashable] = {}
    visited_tickets: set[Hashable] = {start}
    visited_windows: set[Hashable] = set()

    # Each frame: [ticket, index of next adjacent window to try]
    stack: list[list] = [[start, 0]]

    while stack:
        frame = stack[-1]
        ticket: Hashable = frame[0]
        neighbors = adjacency.get(ticket, ())
        descended = False

        while frame[1] < len(neighbors):
            window = neighbors[frame[1]]
            frame[1] += 1
            if window in visited_windows:
                continue
            visited_windows.add(window)

            current = window_to_ticket.get(window)
            if current is None:
                # Free window: flip the whole alternating path.
                ticket_to_window[ticket] = window
                window_to_ticket[window] = ticket
                node = ticket
                while node != start:
                    via = reached_via[node]
                    previous = parent[node]
                    window_to_ticket[via] = previous
                    ticket_to_window[previous] = via
                    node = previous
                return True

            if current in visited_tickets:
                continue
            visited_tickets.add(current)
            reached_via[current] = window
            parent[current] = ticket
            stack.append([current, 0])
            descended = True
            break

        if not descended:
            stack.pop()

    return False
