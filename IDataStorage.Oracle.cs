// Copyright (c) .NET Core Community. All rights reserved.
// Licensed under the MIT License. See License.txt in the project root for license information.

using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using DotNetCore.CAP.Internal;
using DotNetCore.CAP.Messages;
using DotNetCore.CAP.Monitoring;
using DotNetCore.CAP.Persistence;
using DotNetCore.CAP.Serialization;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;

namespace DotNetCore.CAP.Oracle;

public class OracleDataStorage : IDataStorage
{
    private readonly IOptions<CapOptions> _capOptions;
    private readonly IStorageInitializer _initializer;
    private readonly string _lockName;
    private readonly IOptions<OracleOptions> _options;
    private readonly string _pubName;
    private readonly string _recName;
    private readonly ISerializer _serializer;
    private readonly ISnowflakeId _snowflakeId;

    public OracleDataStorage(
        IOptions<OracleOptions> options,
        IOptions<CapOptions> capOptions,
        IStorageInitializer initializer,
        ISerializer serializer,
        ISnowflakeId snowflakeId)
    {
        _options = options;
        _capOptions = capOptions;
        _initializer = initializer;
        _serializer = serializer;
        _snowflakeId = snowflakeId;
        _pubName = initializer.GetPublishedTableName();
        _recName = initializer.GetReceivedTableName();
        _lockName = initializer.GetLockTableName();
    }

    public async Task<bool> AcquireLockAsync(string key, TimeSpan ttl, string instance,
        CancellationToken token = default)
    {
        var sql =
            $@"UPDATE {_lockName} SET ""Instance""=:Instance,""LastLockTime""=:LastLockTime WHERE ""Key""=:Key AND ""LastLockTime"" < :TTL";
        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        object[] sqlParams =
        {
            new OracleParameter("Instance", instance),
            new OracleParameter("LastLockTime", DateTime.Now),
            new OracleParameter("Key", key),
            new OracleParameter("TTL", DateTime.Now.Subtract(ttl))
        };
        var opResult = await connection.ExecuteNonQueryAsync(sql, sqlParams: sqlParams).ConfigureAwait(false);
        return opResult > 0;
    }

    public async Task ReleaseLockAsync(string key, string instance, CancellationToken token = default)
    {
        var sql =
            $@"UPDATE {_lockName} SET ""Instance""='',""LastLockTime""=:LastLockTime WHERE ""Key""=:Key AND ""Instance""=:Instance";
        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        object[] sqlParams =
        {
            new OracleParameter("Instance", instance),
            new OracleParameter("LastLockTime", DbConnectionExtensions.OracleEpoch),
            new OracleParameter("Key", key)
        };
        await connection.ExecuteNonQueryAsync(sql, sqlParams: sqlParams).ConfigureAwait(false);
    }

    public async Task RenewLockAsync(string key, TimeSpan ttl, string instance, CancellationToken token = default)
    {
        var seconds = ttl.TotalSeconds.ToString(CultureInfo.InvariantCulture);
        var sql =
            $@"UPDATE {_lockName} SET ""LastLockTime""=""LastLockTime"" + NUMTODSINTERVAL({seconds}, 'SECOND') WHERE ""Key""=:Key AND ""Instance""=:Instance";
        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        object[] sqlParams =
        {
            new OracleParameter("Instance", instance),
            new OracleParameter("Key", key)
        };
        await connection.ExecuteNonQueryAsync(sql, sqlParams: sqlParams).ConfigureAwait(false);
    }

    public async Task ChangePublishStateToDelayedAsync(string[] ids)
    {
        if (ids == null || ids.Length == 0) return;

        var sql =
            $@"UPDATE {_pubName} SET ""StatusName""='{StatusName.Delayed}' WHERE ""Id"" IN ({string.Join(',', ids)})";
        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        await connection.ExecuteNonQueryAsync(sql).ConfigureAwait(false);
    }

    public async Task ChangePublishStateAsync(MediumMessage message, StatusName state, object? transaction = null)
    {
        await ChangeMessageStateAsync(_pubName, message, state, transaction).ConfigureAwait(false);
    }

    public async Task ChangeReceiveStateAsync(MediumMessage message, StatusName state)
    {
        await ChangeMessageStateAsync(_recName, message, state).ConfigureAwait(false);
    }

    public async Task<MediumMessage> StoreMessageAsync(string name, Message content, object? transaction = null)
    {
        var sql =
            $@"INSERT INTO {_pubName}(""Id"",""Version"",""Name"",""Content"",""Retries"",""Added"",""ExpiresAt"",""StatusName"")" +
            $@" VALUES(:Id,'{_options.Value.Version}',:Name,:Content,:Retries,:Added,:ExpiresAt,:StatusName)";

        var message = new MediumMessage
        {
            DbId = content.GetId(),
            Origin = content,
            Content = _serializer.Serialize(content),
            Added = DateTime.Now,
            ExpiresAt = null,
            Retries = 0
        };

        object[] sqlParams =
        {
            new OracleParameter("Id", message.DbId),
            new OracleParameter("Name", name),
            DbConnectionExtensions.CreateClobParameter("Content", message.Content),
            new OracleParameter("Retries", message.Retries),
            new OracleParameter("Added", message.Added),
            new OracleParameter("ExpiresAt", message.ExpiresAt.HasValue ? message.ExpiresAt.Value : DBNull.Value),
            new OracleParameter("StatusName", nameof(StatusName.Scheduled))
        };

        if (transaction == null)
        {
            await using var connection = new OracleConnection(_options.Value.ConnectionString);
            await connection.ExecuteNonQueryAsync(sql, sqlParams: sqlParams).ConfigureAwait(false);
        }
        else
        {
            var dbTrans = transaction as DbTransaction;
            if (dbTrans == null && transaction is IDbContextTransaction dbContextTrans)
                dbTrans = dbContextTrans.GetDbTransaction();

            var conn = dbTrans!.Connection!;
            await conn.ExecuteNonQueryAsync(sql, dbTrans, sqlParams).ConfigureAwait(false);
        }

        return message;
    }

    public async Task StoreReceivedExceptionMessageAsync(string name, string group, string content)
    {
        object[] sqlParams =
        {
            new OracleParameter("Id", _snowflakeId.NextId().ToString()),
            new OracleParameter("Name", name),
            new OracleParameter("Group", group),
            DbConnectionExtensions.CreateClobParameter("Content", content),
            new OracleParameter("Retries", _capOptions.Value.FailedRetryCount),
            new OracleParameter("Added", DateTime.Now),
            new OracleParameter("ExpiresAt", DateTime.Now.AddSeconds(_capOptions.Value.FailedMessageExpiredAfter)),
            new OracleParameter("StatusName", nameof(StatusName.Failed))
        };

        await StoreReceivedMessage(sqlParams).ConfigureAwait(false);
    }

    public async Task<MediumMessage> StoreReceivedMessageAsync(string name, string group, Message message)
    {
        var mdMessage = new MediumMessage
        {
            DbId = _snowflakeId.NextId().ToString(),
            Origin = message,
            Added = DateTime.Now,
            ExpiresAt = null,
            Retries = 0
        };

        object[] sqlParams =
        {
            new OracleParameter("Id", mdMessage.DbId),
            new OracleParameter("Name", name),
            new OracleParameter("Group", group),
            DbConnectionExtensions.CreateClobParameter("Content", _serializer.Serialize(mdMessage.Origin)),
            new OracleParameter("Retries", mdMessage.Retries),
            new OracleParameter("Added", mdMessage.Added),
            new OracleParameter("ExpiresAt", mdMessage.ExpiresAt.HasValue ? mdMessage.ExpiresAt.Value : DBNull.Value),
            new OracleParameter("StatusName", nameof(StatusName.Scheduled))
        };

        await StoreReceivedMessage(sqlParams).ConfigureAwait(false);
        return mdMessage;
    }

    public async Task<int> DeleteExpiresAsync(string table, DateTime timeout, int batchCount = 1000,
        CancellationToken token = default)
    {
        await using var connection = new OracleConnection(_options.Value.ConnectionString);

        // Inline batchCount: Oracle may reject bind variables in FETCH FIRST.
        return await connection.ExecuteNonQueryAsync(
            $@"DELETE FROM {table} WHERE ""Id"" IN (
                   SELECT ""Id"" FROM (
                       SELECT ""Id""
                       FROM {table}
                       WHERE ""ExpiresAt"" < :timeout
                       AND ""StatusName"" IN ('{StatusName.Succeeded}', '{StatusName.Failed}')
                       ORDER BY ""Id""
                       FETCH FIRST {batchCount} ROWS ONLY
                   )
               )",
            null,
            new OracleParameter("timeout", timeout)).ConfigureAwait(false);
    }

    public Task<IEnumerable<MediumMessage>> GetPublishedMessagesOfNeedRetry(TimeSpan lookbackSeconds)
    {
        return GetMessagesOfNeedRetryAsync(_pubName, lookbackSeconds);
    }

    public Task<IEnumerable<MediumMessage>> GetReceivedMessagesOfNeedRetry(TimeSpan lookbackSeconds)
    {
        return GetMessagesOfNeedRetryAsync(_recName, lookbackSeconds);
    }

    public async Task<int> DeleteReceivedMessageAsync(long id)
    {
        var sql = $@"DELETE FROM {_recName} WHERE ""Id""={id}";

        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        return await connection.ExecuteNonQueryAsync(sql).ConfigureAwait(false);
    }

    public async Task<int> DeletePublishedMessageAsync(long id)
    {
        var sql = $@"DELETE FROM {_pubName} WHERE ""Id""={id}";

        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        return await connection.ExecuteNonQueryAsync(sql).ConfigureAwait(false);
    }

    public async Task ScheduleMessagesOfDelayedAsync(Func<object, IEnumerable<MediumMessage>, Task> scheduleTask,
        CancellationToken token = default)
    {
        var sql =
            $@"SELECT ""Id"",""Content"",""Retries"",""Added"",""ExpiresAt"" FROM {_pubName} WHERE ""Version""=:Version " +
            $@"AND ((""ExpiresAt""< :TwoMinutesLater AND ""StatusName"" = '{StatusName.Delayed}') OR (""ExpiresAt""< :OneMinutesAgo AND ""StatusName"" = '{StatusName.Queued}')) " +
            $@"FETCH FIRST {_capOptions.Value.SchedulerBatchSize} ROWS ONLY FOR UPDATE SKIP LOCKED";

        object[] sqlParams =
        {
            new OracleParameter("Version", _capOptions.Value.Version),
            new OracleParameter("TwoMinutesLater", DateTime.Now.AddMinutes(2)),
            new OracleParameter("OneMinutesAgo", DateTime.Now.AddMinutes(-1))
        };

        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        await connection.OpenAsync(token).ConfigureAwait(false);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, token)
            .ConfigureAwait(false);

        var messageList = await connection.ExecuteReaderAsync(sql, async reader =>
        {
            var messages = new List<MediumMessage>();
            while (await reader.ReadAsync(token).ConfigureAwait(false))
            {
                messages.Add(new MediumMessage
                {
                    DbId = reader.GetInt64Value(0).ToString(),
                    Origin = _serializer.Deserialize(reader.GetTextValue(1))!,
                    Retries = reader.GetInt32Value(2),
                    Added = reader.GetDateTime(3),
                    ExpiresAt = reader.GetDateTime(4)
                });
            }

            return messages;
        }, transaction, sqlParams).ConfigureAwait(false);

        await scheduleTask(transaction, messageList);

        await transaction.CommitAsync(token).ConfigureAwait(false);
    }

    public IMonitoringApi GetMonitoringApi()
    {
        return new OracleMonitoringApi(_options, _initializer, _serializer);
    }

    private async Task ChangeMessageStateAsync(string tableName, MediumMessage message, StatusName state,
        object? transaction = null)
    {
        var sql =
            $@"UPDATE {tableName} SET ""Content""=:Content,""Retries""=:Retries,""ExpiresAt""=:ExpiresAt,""StatusName""=:StatusName WHERE ""Id""=:Id";

        object[] sqlParams =
        {
            new OracleParameter("Id", message.DbId),
            DbConnectionExtensions.CreateClobParameter("Content", _serializer.Serialize(message.Origin)),
            new OracleParameter("Retries", message.Retries),
            new OracleParameter("ExpiresAt", message.ExpiresAt.HasValue ? message.ExpiresAt.Value : DBNull.Value),
            new OracleParameter("StatusName", state.ToString("G"))
        };

        if (transaction == null)
        {
            await using var connection = new OracleConnection(_options.Value.ConnectionString);
            await connection.ExecuteNonQueryAsync(sql, sqlParams: sqlParams).ConfigureAwait(false);
        }
        else
        {
            var dbTrans = transaction as DbTransaction;
            if (dbTrans == null && transaction is IDbContextTransaction dbContextTrans)
                dbTrans = dbContextTrans.GetDbTransaction();

            var conn = dbTrans!.Connection!;
            await conn.ExecuteNonQueryAsync(sql, dbTrans, sqlParams).ConfigureAwait(false);
        }
    }

    private async Task StoreReceivedMessage(object[] sqlParams)
    {
        var sql =
            $@"INSERT INTO {_recName}(""Id"",""Version"",""Name"",""Group"",""Content"",""Retries"",""Added"",""ExpiresAt"",""StatusName"") " +
            $@"VALUES(:Id,'{_options.Value.Version}',:Name,:Group,:Content,:Retries,:Added,:ExpiresAt,:StatusName)";

        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        await connection.ExecuteNonQueryAsync(sql, sqlParams: sqlParams).ConfigureAwait(false);
    }

    private async Task<IEnumerable<MediumMessage>> GetMessagesOfNeedRetryAsync(string tableName, TimeSpan lookbackSeconds)
    {
        var fourMinAgo = DateTime.Now.Subtract(lookbackSeconds);
        var sql =
            $@"SELECT ""Id"",""Content"",""Retries"",""Added"" FROM {tableName} WHERE ""Retries""<:Retries " +
            $@"AND ""Version""=:Version AND ""Added""<:Added AND ""StatusName"" IN ('{StatusName.Failed}','{StatusName.Scheduled}') " +
            @"FETCH FIRST 200 ROWS ONLY";

        object[] sqlParams =
        {
            new OracleParameter("Retries", _capOptions.Value.FailedRetryCount),
            new OracleParameter("Version", _capOptions.Value.Version),
            new OracleParameter("Added", fourMinAgo)
        };

        await using var connection = new OracleConnection(_options.Value.ConnectionString);
        var result = await connection.ExecuteReaderAsync(sql, async reader =>
        {
            var messages = new List<MediumMessage>();
            while (await reader.ReadAsync().ConfigureAwait(false))
            {
                messages.Add(new MediumMessage
                {
                    DbId = reader.GetInt64Value(0).ToString(),
                    Origin = _serializer.Deserialize(reader.GetTextValue(1))!,
                    Retries = reader.GetInt32Value(2),
                    Added = reader.GetDateTime(3)
                });
            }

            return messages;
        }, sqlParams: sqlParams).ConfigureAwait(false);

        return result;
    }
}
