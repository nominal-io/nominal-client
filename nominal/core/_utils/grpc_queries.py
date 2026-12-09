"""Compose protobuf search filters within the limits of their service."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Callable, Generic, Sequence, TypeVar

from google.protobuf.message import Message

from nominal._utils.iterator_tools import batched

_Query = TypeVar("_Query", bound=Message)


class QueryOperator(Enum):
    AND = "and"
    OR = "or"


@dataclass(frozen=True, kw_only=True)
class QueryGroups(Generic[_Query]):
    """The query message, child-list wrapper, and group size declared by one protobuf schema."""

    _query_type: type[_Query]
    _child_list: Callable[[Sequence[_Query]], Message]
    max_children: int

    @staticmethod
    def create(
        query_type: type[_Query], child_list: Callable[[Sequence[_Query]], Message], *, max_children: int
    ) -> QueryGroups[_Query]:
        """Build a grouping configuration whose nesting can reduce the number of clauses."""
        if max_children < 2:
            raise ValueError("A nested query group must allow at least two children")
        return QueryGroups(_query_type=query_type, _child_list=child_list, max_children=max_children)

    def join(self, operator: QueryOperator, clauses: Sequence[_Query], *, wrap_single: bool = False) -> _Query:
        """Combine nonempty clauses in order, nesting the same operator at every level."""
        if not clauses:
            raise ValueError("Cannot join an empty sequence of query clauses")
        if len(clauses) == 1 and not wrap_single:
            return clauses[0]

        def group(children: Sequence[_Query]) -> _Query:
            # Protobuf names these fields 'and' and 'or', both reserved Python keywords.
            fields: dict[str, Message] = {operator.value: self._child_list(children)}
            return self._query_type(**fields)

        while len(clauses) > self.max_children:
            clauses = [group(batch) for batch in batched(clauses, self.max_children)]
        return group(clauses)
