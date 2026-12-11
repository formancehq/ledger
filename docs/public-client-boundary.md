# Public client boundary

The shared module `pkg/proto/v3` owns public protobuf types and descriptors.
The Ledger server keeps backend-only state under `internal/proto`; external
consumers must not import those internal packages.

The public gRPC client is a separate Go module under `pkg/client/v3`. Its
schemas are generated under `pkg/client/v3/proto`, while its Go package aliases
the shared types and provides gRPC clients. Applications, SDK consumers, Ledger CLI dialers, and the E2E client harness
use this module. The server registers services through the shared protobuf
module. E2E calls use the public stubs and protocol metadata against a Ledger
server in the same process, exercising shared descriptor registration.

The client module uses `protoc-gen-go-grpc` for its client stubs. The shared
module runs the protobuf, vtprotobuf, reader, JSON, and other generators for
the types used by both server and client.

The protobufs under `misc/proto/` are the canonical source. The public `.proto`
files under `pkg/client/v3/proto/` are a generated projection of that source:
they contain the public service closure and use the public Go package path. The
projection is file-level: backend-only declarations must live in an excluded
schema such as `internal_state.proto`; adding a private message to a selected
public file publishes it. The generated Go package is one consumer of the
projection; other consumers (for example TypeScript generators) should use the
projection, never edit the projection by hand.

The shared module `pkg/proto/v3` owns the public generated Go types and their
protobuf descriptors. Backend packages import those types directly; the
`internal/proto/*` packages retain only private generated state and small alias
facades for compatibility. This gives a server and its public client one
descriptor owner in the same process, so files such as `signature.proto` are
registered only once. The standalone `pkg/client/v3` module aliases the shared
types and adds the public gRPC client surface; it does not generate a second
descriptor copy.

Run `just generate-proto generate-public-client` after changing a schema in
`misc/proto/`. The Git commit hook and CI dirty check run both generators.
Generated private bindings import public types directly from the shared
module. Server-only generators and helpers remain private.

The release workflow publishes nested Go-module tags in a second phase. A root
`vX.Y.Z` tag first builds the server release and opens an automated PR that
records the root tag commit in `pkg/client/v3/go.mod` and sets its requirement
to `pkg/proto/v3@vX.Y.Z`. The commit record keeps the publication PR non-empty
when the dependency already matches the release. Once that PR is
merged, the publication workflow tags `pkg/proto/vX.Y.Z` first and then
`pkg/client/vX.Y.Z` from the merged commit. This keeps the dependency resolvable
without ever creating a stable module tag from an RC commit; the local
`replace` directive remains only for monorepo development.

If the publication PR merges and either tag is missing, rerun the publication
job for that PR. It checks existing tags against the original merge commit
before publishing a missing tag. Release preparation can recover the same
commit from the merged PR when both publication branches have been deleted
and neither tag has been pushed.

If preparing the publication PR fails, rerun the `PreparePublicModules` job.
It depends on a successful server release and can be retried without rebuilding
or re-uploading the server release assets.
