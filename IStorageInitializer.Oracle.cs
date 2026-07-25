// Copyright (c) .NET Core Community. All rights reserved.
// Licensed under the MIT License. See License.txt in the project root for license information.

using System;
using System.Threading;
using System.Threading.Tasks;
using DotNetCore.CAP.Persistence;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;

namespace DotNetCore.CAP.Oracle;

public class OracleStorageInitializer : IStorageInitializer
{
    private readonly IOptions<CapOptions> _capOptions;
    private readonly ILogger _logger;
    private readonly IOptions<OracleOptions> _options;

    public OracleStorageInitializer(
        ILogger<OracleStorageInitializer> logger,
        IOptions<OracleOptions> options,
        IOptions<CapOptions> capOptions)
    {
        _options = options;
        _logger = logger;
        _capOptions = capOptions;
    }

    public virtual string GetPublishedTableName()
    {
        return $"\"{_options.Value.Schema}\".\"published\"";
    }

    public virtual string GetReceivedTableName()
    {
        return $"\"{_options.Value.Schema}\".\"received\"";
    }

    public virtual string GetLockTableName()
    {
        return $"\"{_options.Value.Schema}\".\"lock\"";
    }

    public async Task InitializeAsync(CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested) return;

        var sql = CreateDbTablesScript(_options.Value.Schema);
        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        object[] sqlParams =
        {
            new OracleParameter("PubKey", $"publish_retry_{_capOptions.Value.Version}"),
            new OracleParameter("RecKey", $"received_retry_{_capOptions.Value.Version}"),
            new OracleParameter("LastLockTime", DbConnectionExtensions.OracleEpoch)
        };
        await connection.ExecuteNonQueryAsync(sql, sqlParams: sqlParams).ConfigureAwait(false);

        _logger.LogDebug("Ensuring all create database tables script are applied.");
    }

    protected virtual string CreateDbTablesScript(string schema)
    {
        var received = GetReceivedTableName();
        var published = GetPublishedTableName();
        var lockTable = GetLockTableName();
        // Escape single quotes for embedding in PL/SQL literals / comparisons.
        var owner = schema.Replace("'", "''");

        // Schema must already exist (typically the connected Oracle user).
        // Quoted identifiers keep names case-sensitive, matching PostgreSQL-style usage.
        var batchSql = $@"
DECLARE
  v_count NUMBER;
BEGIN
  SELECT COUNT(*) INTO v_count FROM ALL_TABLES WHERE OWNER = '{owner}' AND TABLE_NAME = 'received';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE '
      CREATE TABLE {received} (
        ""Id"" NUMBER(19) NOT NULL,
        ""Version"" NVARCHAR2(20),
        ""Name"" NVARCHAR2(400) NOT NULL,
        ""Group"" NVARCHAR2(200),
        ""Content"" NCLOB,
        ""Retries"" NUMBER(10),
        ""Added"" TIMESTAMP(7) NOT NULL,
        ""ExpiresAt"" TIMESTAMP(7),
        ""StatusName"" NVARCHAR2(50) NOT NULL,
        CONSTRAINT ""PK_{owner}_received"" PRIMARY KEY (""Id"")
      )';
    EXECUTE IMMEDIATE 'CREATE INDEX ""IX_{owner}_rec_VES"" ON {received} (""Version"", ""ExpiresAt"", ""StatusName"")';
    EXECUTE IMMEDIATE 'CREATE INDEX ""IX_{owner}_rec_ES"" ON {received} (""ExpiresAt"", ""StatusName"")';
  END IF;

  SELECT COUNT(*) INTO v_count FROM ALL_TABLES WHERE OWNER = '{owner}' AND TABLE_NAME = 'published';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE '
      CREATE TABLE {published} (
        ""Id"" NUMBER(19) NOT NULL,
        ""Version"" NVARCHAR2(20),
        ""Name"" NVARCHAR2(200) NOT NULL,
        ""Content"" NCLOB,
        ""Retries"" NUMBER(10),
        ""Added"" TIMESTAMP(7) NOT NULL,
        ""ExpiresAt"" TIMESTAMP(7),
        ""StatusName"" NVARCHAR2(40) NOT NULL,
        CONSTRAINT ""PK_{owner}_published"" PRIMARY KEY (""Id"")
      )';
    EXECUTE IMMEDIATE 'CREATE INDEX ""IX_{owner}_pub_VES"" ON {published} (""Version"", ""ExpiresAt"", ""StatusName"")';
    EXECUTE IMMEDIATE 'CREATE INDEX ""IX_{owner}_pub_ES"" ON {published} (""ExpiresAt"", ""StatusName"")';
  END IF;
";

        if (_capOptions.Value.UseStorageLock)
        {
            batchSql += $@"
  SELECT COUNT(*) INTO v_count FROM ALL_TABLES WHERE OWNER = '{owner}' AND TABLE_NAME = 'lock';
  IF v_count = 0 THEN
    EXECUTE IMMEDIATE '
      CREATE TABLE {lockTable} (
        ""Key"" NVARCHAR2(128) NOT NULL,
        ""Instance"" NVARCHAR2(256),
        ""LastLockTime"" TIMESTAMP(7),
        CONSTRAINT ""PK_{owner}_lock"" PRIMARY KEY (""Key"")
      )';
  END IF;

  MERGE INTO {lockTable} t
  USING (SELECT :PubKey AS k FROM DUAL) s
  ON (t.""Key"" = s.k)
  WHEN NOT MATCHED THEN
    INSERT (""Key"", ""Instance"", ""LastLockTime"") VALUES (:PubKey, '', :LastLockTime);

  MERGE INTO {lockTable} t
  USING (SELECT :RecKey AS k FROM DUAL) s
  ON (t.""Key"" = s.k)
  WHEN NOT MATCHED THEN
    INSERT (""Key"", ""Instance"", ""LastLockTime"") VALUES (:RecKey, '', :LastLockTime);
";
        }

        batchSql += @"
END;";
        return batchSql;
    }
}
