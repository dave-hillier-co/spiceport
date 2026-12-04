# Spiceport

A SpiceDB-compatible **rearchitecture** of [SpiceDB](https://github.com/authzed/spicedb) —
the open-source implementation of Google's [Zanzibar](https://authzed.com/zanzibar)
authorization system — on **.NET 10** and **Microsoft Orleans** (virtual actors). The
graph-evaluation engine and schema compiler are ported faithfully; the system around them —
dispatch, caching, storage, distribution — is re-founded on a virtual-actor runtime rather
than translated mechanism-for-mechanism.

Spiceport answers the Zanzibar question — *"can subject X perform action Y on resource Z?"* —
from a relationship graph defined by a schema, and it does so by running the recursive
permission-check dispatch on Orleans grains. It speaks the `authzed.api.v1` gRPC protocol, so
the official [`zed`](https://github.com/authzed/zed) CLI and SpiceDB clients work against it.

## Why Orleans

SpiceDB hand-rolls three distributed-systems mechanisms in its dispatch layer — consistent-hash
request routing (for cache locality), in-flight request coalescing (singleflight), and cluster
membership/rebalancing. Those are exactly what a virtual-actor runtime provides natively. So
Spiceport keeps the part that is genuinely hard — the graph-evaluation engine and the schema
compiler — and lets Orleans replace the distribution plumbing:

- The recursive Check decomposes into pure, cacheable **sub-problems**. Each sub-problem is a
  grain identity. The grain directory gives the cache locality consistent-hash routing bought;
  single activation gives singleflight; inter-silo calls replace SpiceDB's remote-dispatch RPC
  layer.
- A **dispatcher seam** (`IDispatcher`) mediates every sub-problem, so the same engine runs
  unchanged whether a sub-problem resolves in-process or hops to another silo.
- Every sub-problem is a grain call and the **grain directory** owns location — there is no
  hand-rolled ownership computation or consistent-hash ring; identical concurrent sub-problems
  coalesce on the single activation the directory finds or creates.

The full design rationale is in [`docs/architecture-analysis.md`](docs/architecture-analysis.md).

## What works

- **Permission queries**: Check, BatchCheck/CheckBulkPermissions, ExpandPermissionTree,
  LookupResources, LookupSubjects.
- **Schema & data**: WriteSchema/ReadSchema (dynamic, versioned), Write/Read/Delete
  relationships, bulk import/export, Watch (changefeed).
- **Schema introspection**: ReflectSchema, DiffSchema, ComputablePermissions, DependentRelations.
- **ReBAC + ABAC**: unions / intersections / exclusions, arrows (tupleset-to-userset),
  wildcards, nested & recursive groups, **caveats** (CEL) and **relationship expiration**.
- **Consistency**: ZedTokens with minimize-latency / at-least-as-fresh / fully-consistent /
  at-exact-snapshot semantics (read-your-writes).
- **Write safety**: preconditions (must-match / must-not-match) and schema-change validation.
- **Storage**: the datastore is an **event-sourced cluster-singleton Orleans grain** — an
  append-only log of changes is the source of truth, engine reads go through per-key graph-shard
  grains folded from that log, and the same feed drives Watch. Durable via Orleans grain storage (in-memory for dev,
  **PostgreSQL** via AdoNet) with no application SQL schema. SpiceDB's consistency conformance
  corpus passes against both the reference datastore oracle and the grain mesh.
- **Relationship counters** (ExperimentalService): register/unregister a named counter over a
  filter and count matching relationships at a revision (computed on demand).
- **`authzed.api.v1`** gRPC surface — verified end to end with the real `zed` CLI (schema,
  relationships, check, lookups, backup/restore).

## Project layout

```
src/
  Spiceport.Core              core model: ObjectAndRelation, Relationship, schema model,
                              Revision/ZedToken, tuple string parsing
  Spiceport.Datastore         datastore abstraction + the MVCC state model (fold, snapshot reader,
                              transaction) + the ReferenceDatastore conformance oracle
  Spiceport.Server            the engine and the mesh, in one project:
                              Schema/  schema DSL compiler (lexer -> parser -> compiler) + reachability graph
                              Engine/  Check/Expand/Lookup engine + the IDispatcher seam + caching dispatcher
                              Grains/  dispatch mesh, placement, schema/relationships, the event-sourced
                                       datastore grain + graph-shard grains, Watch, Leopard index
                              Grains.Abstractions/  grain interfaces + serializable DTOs
  Spiceport.Silo              standalone Orleans silo host
  Spiceport.Api               co-hosted silo + ASP.NET Core gRPC (authzed.api.v1 + internal)
  Spiceport.Protos            protobuf contracts (vendored authzed.api.v1 + internal)
tests/                        xUnit; engine/schema/datastore unit tests, the SpiceDB conformance
                              corpus, and Orleans TestingHost mesh tests
docs/                         architecture analysis + the Zanzibar paper
```

## Build & test

Requires the .NET 10 SDK (`global.json` selects the latest installed stable .NET 10 feature band).
Building the solution also requires the Aspire 17.0.1 CLI bundle for the AppHost.
Docker is required for the hosting/initialization, grain-storage durability and real-SpiceDB differential tests
(Testcontainers runs PostgreSQL and SpiceDB containers).

```bash
dotnet build                 # build the solution
dotnet test                  # run all tests (container tests start PostgreSQL and SpiceDB)
```

NuGet package versions are managed centrally in [`Directory.Packages.props`](Directory.Packages.props)
using Central Package Management (CPM). Project files declare versionless `PackageReference` items;
update the central file to change a package version across the solution.

Orleans packages are pinned to **10.4.2**; .NET platform packages and Npgsql stay on the **10.x**
release line. Tests use **xunit.v3.mtp-off 4.0.3** with the VSTest adapter, so the `dotnet test`
commands above and CI continue to use VSTest. Dynamic skips use xUnit v3's built-in assertions.

依赖版本统一由根目录 `Directory.Packages.props` 管理。目标框架和 SDK 保持 .NET 10，
Orleans 固定为 10.4.2，.NET 平台包及 Npgsql 使用 10.x 稳定版本，不引入 11.x 包。
测试框架迁移为 `xunit.v3.mtp-off 4.0.3`，继续通过 VSTest 和 `dotnet test` 运行；
动态跳过测试使用 xUnit v3 内置断言，Docker 不可用时仍显式报告容器测试跳过。

## Run

For a single local entry point that starts PostgreSQL, initializes Orleans storage, starts the API
and exposes telemetry in the Aspire Dashboard, see [the hosting guide](hosting/README.md):

```bash
aspire run --apphost hosting/Spiceport.AppHost/Spiceport.AppHost.csproj
```

使用上述 AppHost 可统一启动 PostgreSQL、存储初始化程序及 API，并查看 Aspire 和 Orleans Dashboard。
详见 [hosting 使用说明](hosting/README.md)。

The API host co-hosts an Orleans silo and the gRPC services in one process:

```bash
dotnet run --project src/Spiceport.Api --launch-profile https   # serves https://localhost:7022 (HTTP/2)
```

Then drive it with the real `zed` CLI (uses the dev certificate; any token, the server is
auth-agnostic):

```bash
zed schema write schema.zed --endpoint localhost:7022 --token any --no-verify-ca
zed relationship create document:readme viewer user:alice --endpoint localhost:7022 --token any --no-verify-ca
zed permission check document:readme view user:alice --endpoint localhost:7022 --token any --no-verify-ca   # => true
```

gRPC requires the HTTP/2 (https) endpoint.

### Durable datastore storage

The whole datastore (relationships, schema, counters) lives behind a single cluster-singleton Orleans
grain. It is **event-sourced**: an append-only log of changes is the source of truth and the
materialized state is the fold, so a write is a cheap version-checked append rather than a whole-state
rewrite, the log offset is the global revision, and engine reads go through per-key graph-shard
grains folded from the log (no per-Check full fetch). By default the grain uses in-memory grain storage, so the localhost dev
host needs no external dependency but the state is lost on restart. To make it durable, point the silo
at a Postgres database via the `ConnectionStrings:OrleansStorage` configuration key (env form
`ConnectionStrings__OrleansStorage`, fallback key `Storage:ConnectionString`):

```bash
export ConnectionStrings__OrleansStorage="Host=localhost;Port=5432;Database=spiceport;Username=postgres;Password=postgres"
```

When that key is set the silo persists the grain via Orleans AdoNet grain storage and the state
survives silo restart and activation migration. The target database must first have the Orleans
AdoNet schema applied — run `PostgreSQL-Main.sql` then `PostgreSQL-Persistence.sql` (shipped with the
`Microsoft.Orleans.Persistence.AdoNet` package / the Orleans repo). The provider is configured to use
the binary grain-storage serializer so relationship caveat context (JSON values) round-trips intact.

## Attribution & license

Spiceport is a derivative work of [SpiceDB](https://github.com/authzed/spicedb) by
[AuthZed](https://authzed.com), which is licensed under the Apache License 2.0. The vendored
`authzed.api.v1` protobuf definitions are AuthZed's. This repository is intended to be
distributed under the Apache License 2.0; see `LICENSE`/`NOTICE` for the full terms and
attribution.
