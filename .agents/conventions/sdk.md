# SDK contracts and resource wrappers

These conventions apply to new and changed code. Read the affected implementation and
callers alongside this guide; examples do not require unrelated code to be normalized.

## Exposing a new API object

Start with the caller's workflow and the generated response type. Find a neighboring
wrapper using the same transport and lifecycle; copy its responsibilities, not its whole
shape. [Secret](../../python/nominal/core/secret.py) and [Attachment](../../python/nominal/core/attachment.py)
are small gRPC examples. A value object without identity or remote state does not need
service clients or refresh machinery.

1. **Define the SDK shape.** Expose useful Python fields and operations, keeping generated
   models internal. Decide what the response actually tells us: absent metadata is not
   necessarily an empty value, and a search summary may differ from a full resource.
   Avoid hidden network calls just to populate a field during conversion.
2. **Convert in one place.** Put `_from_conjure` or `_from_proto` on the wrapper and reuse
   it from every construction path. For refreshable resources, use the appropriate mixin
   described below. Preserve context the response omits; [ContainerImage](../../python/nominal/core/container_image.py)
   carries its workspace through conversion and refresh explicitly.
3. **Wire only what is needed.** Declare the services used by the wrapper in its `_Clients`
   protocol. If the service is new to the SDK, add it to
   [ClientsBunch](../../python/nominal/core/_clientsbunch.py) and its existing factory construction.
   Reuse that transport setup so authentication, configuration, and retries stay centralized.
4. **Make the object reachable.** Add the relevant client or parent-resource method and
   export the public type from [nominal.core](../../python/nominal/core/__init__.py). Check existing
   construction paths such as search, clone, and template creation when extending an object.
   Add only the entry points the feature needs, not a complete CRUD surface by habit.

Document how callers obtain and use the object. Test the conversion or lifecycle behavior
that could go wrong: field presence, units, context preservation, or refreshing the same
instance. [Container image tests](../../python/tests/core/test_container_image.py) show these cases;
there is no need to reproduce their entire suite for a smaller object.

## Adding an API route

Read the generated request, response, and service method before designing the Python
signature. If the installed bindings lack the route, follow the
[API upgrade skill](../skills/reviewing-nominal-api-bumps/SKILL.md) rather than inventing a
parallel HTTP client or editing generated code.

Put an operation on the object whose identity it uses: `secret.update(...)` rather than
making callers pass its RID back to the client. Creation, lookup, and search usually belong
on `NominalClient`; child operations may belong on their parent resource. Follow neighboring
names and accept SDK objects or RIDs where that is already the convention.

Keep the implementation easy to trace: normalize SDK inputs, construct the request, call
the service, and convert the response. Use the existing workspace resolver, pagination,
and gRPC error translation where applicable. Update methods should use the authoritative
response and refresh path rather than issue a second fetch when the response is sufficient.
Check the omission, empty-value, and failure contracts below before choosing defaults.

Describe caller-visible behavior in the docstring, including what completion means for
asynchronous operations. Test meaningful SDK decisions rather than forwarding alone:
[secret tests](../../python/tests/core/test_secret.py) cover omitted versus cleared fields,
error translation, and pagination. Follow the [test](testing.md) and
[documentation](documentation.md) guides, and use the validation commands in `AGENTS.md`.

## Focused operations and clear results

Each public SDK operation must have one coherent caller-facing responsibility and be
usable as a building block. Keep independently useful operations independently callable.
Do not add optional arguments that turn a focused operation into a multi-resource workflow
when composing the existing calls is just as clear. One responsibility can require several
requests, such as pagination or upload finalization; request count alone is not the test.

Define the result alongside the signature. Return a clear, typed SDK resource or value
that lets callers use the operation's outcome. Do not silently discard an independently
useful resource created as a side effect or require callers to search for it afterward.
Avoid mode-dependent return shapes introduced to accommodate unrelated work. A command
may return `None` when there is no useful result to expose, provided its mutation and
completion semantics are clear; asynchronous work needs a clear completion contract.

For example, keep `NominalClient.create_run(...) -> Run` separate from
`WorkbookTemplate.create_workbook(run=run, ...) -> Workbook`. Adding a workbook-template
argument to `create_run` expands its responsibilities and configuration while hiding the
workbook if it still returns only the run. Callers can instead retain both results:

```python
run = client.create_run(name="Test run", start=start, end=end)
workbook = template.create_workbook(run=run)
```

Returning both objects from an overloaded `create_run` would fix access to the workbook,
but would not justify coupling the operations. If a higher-level workflow provides a
demonstrated benefit beyond saving these calls, propose it separately with a name that
describes the workflow, an explicit typed result exposing its useful outputs, and a
partial-failure contract. Keep the constituent operations reusable. Arguments configuring
the resource being created, or associating existing resources with it, do not by themselves
constitute unrelated responsibilities.

Apply this standard to new and changed APIs. Preserve established signatures and behavior;
existing combined operations need an explicit migration or reviewed exception, not
unrelated cleanup as a condition of another change.

## Deprecating code

Give callers a working migration path before removing a public API. Explain the replacement
and any behavior that does not carry over; a rename and a change in semantics are different
migrations. Keep supported imports, signatures, and behavior working during the transition.
Private implementation details can be removed directly once their callers are updated.

- Use `typing_extensions.deprecated` for whole APIs, following the existing decorators in
  [VideoFile](../../python/nominal/core/video_file.py). For individual arguments, inspect the
  [deprecation helpers](../../python/nominal/_utils/deprecation_tools.py) and choose one that fits
  the actual signature. Verify positional and keyword handling rather than assuming every
  helper supports every call shape. Preserve omitted-versus-explicit-value semantics.
- Make warnings actionable: name the old API, the replacement, and any migration caveat.
  Point the warning at the caller. Warn on use of the deprecated path, not normal use of
  its replacement, and avoid stacking wrappers that warn repeatedly for one operation.
  Reuse an appropriate warning category; introduce a dedicated category only when callers
  need to filter a distinct migration. Do not use logging as a substitute for a warning.
- Keep compatibility code small. Delegate to the canonical implementation when behavior
  is equivalent, or preserve the old path when it is not. Keep aliases where needed;
  do not build a compatibility framework for a single rename.
- Update the public docstring and examples to explain the migration, and describe it in
  the PR so release notes can communicate it. State a removal version or date only when
  maintainers have agreed to it; a deprecation warning alone does not authorize removal.
- Test what the transition could break: old calls still work, the warning has the intended
  category/message and caller location, and replacement calls do not warn. Use focused
  cases rather than repeating the replacement's entire test suite. See
  [warning tests](../../python/tests/test_deprecation_tools.py). Keep warning filters narrow;
  do not silence warnings globally to make legacy tests pass.

When removal is agreed, check public exports, aliases, examples, and callers together.
Remove obsolete compatibility tests and warning filters with the implementation, while
keeping coverage for the replacement's behavior.

## Resource and API contracts

- Preserve public signatures and behavior across releases; deprecate before removal.
  Treat defaults, mutation, return identity, exception types, and blocking/completion
  semantics as API contracts. Identify intentional migrations explicitly rather than
  silently changing them. Prefer required positional parameters and keyword-only
  optional configuration for new APIs; do not break existing signatures to normalize them.
- Preserve `None` versus explicit-empty semantics. Omitted values often delegate defaults
  to the backend, while empty collections clear a value. Avoid `value or default` when
  it collapses these states. Do not invent client-side defaults or validation owned by
  the service without a demonstrated client contract.
- Resource snapshots follow the existing frozen dataclass pattern: a narrow nested
  `_Clients` protocol, `_clients` excluded from repr, and centralized `_from_conjure`
  or `_from_proto` conversion. Keep generated transport objects behind the public SDK
  boundary. Builders, sessions, and value objects need not be resource snapshots.
- Expose the smallest useful public API for the caller's workflow. Keep transport-only
  arguments and orchestration helpers private rather than exporting every backend operation.
  A cleanup must preserve established aliases and signatures unless explicitly deprecated.
- Reuse `RefreshableConjureMixin`, `RefreshableGrpcMixin`, or `RefreshableMixin` in
  `python/nominal/core/_utils/api_tools.py` as appropriate. Updates should refresh the same
  instance from the authoritative response through `_refresh_from_api`; do not add
  competing refresh helpers or call `update_dataclass` directly in update methods.
  Preserve context absent from transport responses, such as the object's workspace.
  See `python/nominal/core/attachment.py` and `python/tests/core/test_container_image.py`.
- Reuse existing RID, timestamp, pagination, label, and property conversion helpers.
  Keep transport conversion in the owning wrapper and domain validation in its owning
  layer. Translate only exceptions that the layer owns; preserve unrelated exceptions
  and their traceback rather than broadly catching and reclassifying them.
- Multi-step operations must have an explicit partial-failure contract. When a later
  request fails, account for already-created resources; do not imply atomicity the
  service does not provide. Recommend rollback only when its safety is established.
- Validate known local preconditions before uploads or destructive changes. For overwrite
  operations, account for input/output aliases before deleting a destination. Serialization
  refactors must preserve readable persisted state, including field names and defaults;
  removing a dependency does not remove its compatibility obligations.

## Semantics that need explicit attention

- Frozen wrappers are snapshots with a supported in-place refresh path, not deeply
  immutable values. Keep read-only mappings/sequences consistent with neighboring wrappers;
  do not expose mutable transport collections or assume a cached derived value survives
  refresh. See [Attachment](../../python/nominal/core/attachment.py) and
  [refresh helpers](../../python/nominal/core/_utils/api_tools.py).
- Workspace selection is centralized. A resource's existing workspace, an explicit selector,
  the client's default, and an all-workspaces search are different contracts. Reuse
  [client selection](../../python/nominal/core/client.py) and
  [resolution](../../python/nominal/core/_clientsbunch.py); do not resolve a default during every
  construction or replace a resource's workspace merely because the client has another one.
- Protobuf presence is not truthiness: an absent field, zero, false, and an explicitly empty
  update can mean different things. Use the schema's `HasField`/`WhichOneof` semantics and
  existing update wrappers where applicable. Decide how unknown enum values behave at the
  specific boundary; read compatibility may differ from validating a new write. See
  [container image conversion](../../python/nominal/core/container_image.py).
- Timestamps and durations use different named aliases in [nominal.ts](../../python/nominal/ts/__init__.py),
  but both are runtime integers. Preserve units, UTC/relative meaning, and nanosecond precision
  using the existing conversion helpers. Do not round-trip integral nanoseconds through float
  seconds or datetime when losslessness is required; retain correct negative-time normalization.
  `datetime` conversion has a different precision contract and must not be described as lossless.
