# DotNetCore.CAP.Oracle

[DotNetCore.CAP](https://github.com/dotnetcore/CAP) 的 Oracle 消息存储扩展。

本项目基于官方 [`DotNetCore.CAP.MySql`](https://github.com/dotnetcore/CAP/tree/master/src/DotNetCore.CAP.MySql) 改造而来，整体结构、扩展注册方式与事务集成模式与 MySQL 实现保持一致，并针对 Oracle 语法、驱动与表结构做了适配。

## 改造说明

| 对比项 | DotNetCore.CAP.MySql | DotNetCore.CAP.Oracle |
| --- | --- | --- |
| 扩展方法 | `UseMySql` | `UseOracle` |
| 配置类 | `MySqlOptions` | `OracleOptions` |
| 数据库驱动 | MySqlConnector / MySql.Data | Oracle.ManagedDataAccess.Core |
| 表命名 | `TableNamePrefix`（前缀） | `Schema`（Schema，默认 `cap`） |
| DDL / SQL | MySQL 语法 | Oracle PL/SQL、双引号标识符等 |

主要保留了 MySQL 扩展中的能力：

- `IDataStorage` / `IStorageInitializer` / `IMonitoringApi` 存储与监控实现
- ADO.NET 与 EF Core 事务与 CAP 本地消息表的集成
- `CapOptions` 扩展注册方式

## 依赖

- .NET 8 / 9 / 10
- [DotNetCore.CAP](https://www.nuget.org/packages/DotNetCore.CAP) `10.0.1+`
- [Oracle.ManagedDataAccess.Core](https://www.nuget.org/packages/Oracle.ManagedDataAccess.Core)

## 快速开始

在 `AddCap` 中配置 Oracle 作为消息持久化存储（消息传输仍需自行选择 RabbitMQ、Kafka 等）：

```csharp
services.AddCap(x =>
{
    // 使用连接字符串
    x.UseOracle("User Id=scott;Password=tiger;Data Source=localhost:1521/ORCL");

    // 或使用配置委托
    // x.UseOracle(opt =>
    // {
    //     opt.ConnectionString = "...";
    //     opt.Schema = "cap";
    // });

    x.UseRabbitMQ("localhost"); // 示例：消息队列
});
```

### 配合 Entity Framework Core

```csharp
services.AddDbContext<AppDbContext>();

services.AddCap(x =>
{
    // 自动从 DbContext 读取连接字符串
    x.UseEntityFramework<AppDbContext>();

    x.UseRabbitMQ("localhost");
});
```

### OracleOptions

| 名称 | 说明 | 类型 | 默认值 |
| --- | --- | --- | --- |
| ConnectionString | Oracle 连接字符串 | string | null |
| Schema | CAP 表所在 Schema | string | `cap` |

> Schema 需事先存在（通常为当前连接用户）。初始化时会在该 Schema 下创建 `published`、`received`、`lock` 等表。

## 事务发布

### ADO.NET

```csharp
private readonly ICapPublisher _capBus;

await using var connection = new OracleConnection(connectionString);
using var transaction = connection.BeginTransaction(_capBus, autoCommit: false);

// 业务写库 ...
await _capBus.PublishAsync("sample.oracle", DateTime.Now);

transaction.Commit();
```

### Entity Framework Core

```csharp
private readonly ICapPublisher _capBus;

using var trans = dbContext.Database.BeginTransaction(_capBus, autoCommit: false);

dbContext.Persons.Add(new Person { Name = "ef.transaction" });
await _capBus.PublishAsync("sample.oracle", DateTime.Now);

await dbContext.SaveChangesAsync();
trans.Commit();
```

## 参考

- [DotNetCore.CAP](https://github.com/dotnetcore/CAP)
- [官方 MySQL 存储文档](https://cap.dotnetcore.xyz/user-guide/en/storage/mysql/)
- 源码参考：[`DotNetCore.CAP.MySql`](https://github.com/dotnetcore/CAP/tree/master/src/DotNetCore.CAP.MySql)
