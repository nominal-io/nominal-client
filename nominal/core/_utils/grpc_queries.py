"""Compose protobuf search filters within the limits of their service."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Callable, Collection, Generic, Iterable, Literal, Sequence, TypeVar

from google.protobuf.message import Message

from nominal._utils.iterator_tools import batched

_Query = TypeVar("_Query", bound=Message)
_Value = TypeVar("_Value")
logger = logging.getLogger(__name__)


def query_batches(values: Collection[_Value], limit: int, *, description: str) -> Iterable[tuple[_Value, ...]]:
    """Split values for a repeated or map filter and warn once if it takes multiple arms."""
    if len(values) > limit:
        logger.warning("Splitting %d %s into groups of up to %d.", len(values), description, limit)
    return batched(values, limit)


@dataclass(frozen=True)
class QueryGroups(Generic[_Query]):
    """The query message, child-list wrapper, and group size declared by one protobuf schema."""

    query_type: type[_Query]
    child_list: Callable[[Sequence[_Query]], Message]
    max_children: int

    def __post_init__(self) -> None:
        if self.max_children < 2:
            raise ValueError("A nested query group must allow at least two children")

    def join(self, operator: Literal["and", "or"], clauses: Sequence[_Query], *, wrap_single: bool = False) -> _Query:
        """Combine nonempty clauses in order, nesting the same operator at every level."""
        if not clauses:
            raise ValueError("Cannot join an empty sequence of query clauses")
        if len(clauses) == 1 and not wrap_single:
            return clauses[0]

        def group(children: Sequence[_Query]) -> _Query:
            # Protobuf names these fields 'and' and 'or', both reserved Python keywords.
            fields: dict[str, Message] = {operator: self.child_list(children)}
            return self.query_type(**fields)

        while len(clauses) > self.max_children:
            clauses = [group(batch) for batch in batched(clauses, self.max_children)]
        return group(clauses)
