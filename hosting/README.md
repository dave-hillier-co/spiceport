# Local hosting / 本地托管

The AppHost uses Aspire **17.0.1** on **net10.0**. It orchestrates the API's existing co-hosted
Orleans silo (**10.4.2**) and PostgreSQL. Package versions remain in root `Directory.Packages.props`.

AppHost 使用 Aspire **17.0.1**，目标框架保持 **net10.0**，统一编排 PostgreSQL 和内置 Orleans
Silo（**10.4.2**）的 API。所有 NuGet 版本仍由根目录 CPM 配置集中管理。

## Run / 启动

Install the .NET 10 SDK and Aspire 17.0.1 CLI, trust the .NET HTTPS development certificate,
and start Docker. From the repository root:

安装 .NET 10 SDK、Aspire 17.0.1 CLI，信任 .NET HTTPS 开发证书，并启动 Docker，然后在仓库根目录运行：

```bash
dotnet dev-certs https --trust
aspire run --apphost hosting/Spiceport.AppHost/Spiceport.AppHost.csproj
```

Use the authenticated Aspire Dashboard URL printed by the CLI. The API gets dynamic HTTP/HTTPS
ports; use its **HTTPS** endpoint for gRPC. Its **Orleans Dashboard** link opens `/orleans/`.
Stop with Ctrl+C, or stop a detached instance explicitly:

使用 CLI 输出的带登录凭据的 Aspire Dashboard 地址。API 使用动态端口，gRPC 客户端应连接 **HTTPS**
端点；资源上的 **Orleans Dashboard** 链接打开 `/orleans/`。前台运行时使用 Ctrl+C 停止；后台实例使用：

```bash
aspire stop --apphost hosting/Spiceport.AppHost/Spiceport.AppHost.csproj
```

The PostgreSQL image is pinned to `postgres:17-alpine` and uses a data volume. Stopping the AppHost
preserves that volume. Keep the AppHost's generated database credentials in its user secrets;
do not commit them or remove the volume to fix a credential/configuration error.

PostgreSQL 固定使用 `postgres:17-alpine`，数据卷在停止 AppHost 后保留。数据库凭据由 AppHost
用户机密管理，不提交到仓库；遇到凭据或配置问题时应修正配置，不通过删除数据卷来处理。

## Startup and storage / 启动顺序与存储

1. PostgreSQL and the `spiceport` database become healthy.
2. `Spiceport.StorageInitializer` runs the stock Orleans Main and Persistence scripts in order.
3. The API starts only after the initializer exits successfully.

PostgreSQL 和数据库就绪后，初始化程序依次执行 Orleans Main/Persistence 脚本，成功退出后才启动 API。
`ConnectionStrings:OrleansStorage` is injected into both processes. The existing `datastore`
provider and its binary serializer are retained; this does not replace storage with `Aspire.Npgsql`.

Initialization takes a PostgreSQL transaction-scoped advisory lock and applies both scripts in one
transaction. It validates existing storage queries and leaves existing grain data untouched. Partial
schemas fail explicitly rather than being dropped or silently repaired. This is bootstrap, not a schema
migration system. The SQL files are the shared, vendored Orleans v10.1.0 scripts also used by durability tests.

初始化通过 PostgreSQL 事务级 advisory lock 串行执行，两份脚本在同一事务中提交。重复启动只校验
已有表和存储查询，不覆盖 Grain 数据；不完整的已有结构会明确失败，不自动删表或修复。
该程序负责首次建表，不承担数据库结构迁移。SQL 脚本与持久化测试共用同一份源码。

## Observability / 可观测性

- `/alive`: process liveness. `/health`: readiness after API seeding, a successful datastore head read,
  and a PostgreSQL connectivity probe when durable storage is configured.
- OpenTelemetry sends structured logs, ASP.NET Core/HTTP/runtime metrics, Orleans metrics and
  application/lifecycle/storage spans, plus Npgsql telemetry, to the collector configured by Aspire.
- Standalone API runs do not export OTLP unless `OTEL_EXPORTER_OTLP_ENDPOINT` is configured.
- `Microsoft.Orleans.Dashboard` **10.4.2** provides the Orleans UI. `Aspire.Hosting.Orleans` is a cluster
  orchestration integration and does not itself provide that UI; it is unnecessary for this single-silo setup.
- The Orleans UI requires both `Development` and `Orleans:Dashboard:Enabled=true` in the API.
  AppHost enables it in local run mode only; set `Orleans__Dashboard__Enabled=false` on the AppHost to opt out.

`/alive` 检查进程存活，`/health` 要求 API 初始化完成、能读取 Orleans 数据版本，且持久化数据库可连接。
Aspire Dashboard 展示结构化日志、指标和链路；Orleans Dashboard 展示 Silo、Grain 和调用情况。
Orleans 界面仅在开发环境且显式启用时开放，发布模式不自动开启。不要将开发 Dashboard 暴露到公网。

## RigSilo local launch / RigSilo 本地启动

For an attended single-silo rig session, the launch profile supplies all required ports and
an independent cluster ID. Run it from the repository root and stop it with Ctrl+C:

单 Silo Rig 人工调试可使用以下 profile，其中已提供全部必需端口和独立的集群 ID。
在仓库根目录运行，结束时使用 Ctrl+C 停止：

```bash
dotnet run --project tools/Spiceport.RigSilo --launch-profile Spiceport.RigSilo
```

The silo/gateway ports are `11121`/`30021`, with the primary on `11121`. gRPC uses plaintext
HTTP/2 at `http://localhost:58553`; the browser opens `http://localhost:58554/healthz`
over HTTP/1.1. Rig metrics are available at `http://localhost:58554/rig/metrics`.
The profile's ports must be free. The rig driver or a gRPC client supplies schema and data;
this host does not seed them at startup. Keep rig sessions outside tests and CI.

Silo/Gateway 端口为 `11121`/`30021`，Primary 端口为 `11121`。gRPC 使用 `58553` 上的
明文 HTTP/2，浏览器访问 `http://localhost:58554/healthz`，指标位于同一 HTTP/1.1
端点的 `/rig/metrics`。请确保端口未被占用；schema 和数据由 Rig 驱动或 gRPC 客户端写入，
宿主不会自动预置。Rig 仅用于人工调试，不放入测试或 CI。

## Verification / 验证

```bash
dotnet test tests/Spiceport.Hosting.Tests
dotnet test tests/Spiceport.Grains.Tests
dotnet list Spiceport.slnx package --vulnerable --include-transitive
```

Initializer tests cover repeat initialization preserving payloads, concurrent initialization,
partial-schema rejection, missing queries and transactional rollback. They use PostgreSQL containers
without starting AppHost/Kestrel. Full-host smoke checks are attended manual checks with explicit teardown,
and must stay outside tests and CI.

初始化测试覆盖幂等、并发、已有数据保留、异常结构和事务回滚。完整 AppHost 联调属于人工验证，
需要显式停止宿主，不放入自动化测试或 CI。使用 `zed` 连接 HTTPS 时可显式指定
`--insecure=false --no-verify-ca`，避免已有客户端上下文的明文连接配置影响本地测试。
