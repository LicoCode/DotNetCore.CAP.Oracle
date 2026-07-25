// Copyright (c) .NET Core Community. All rights reserved.
// Licensed under the MIT License. See License.txt in the project root for license information.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using DotNetCore.CAP.Internal;
using DotNetCore.CAP.Messages;
using DotNetCore.CAP.Monitoring;
using DotNetCore.CAP.Persistence;
using DotNetCore.CAP.Serialization;
using Microsoft.Extensions.Options;
using Oracle.ManagedDataAccess.Client;

namespace DotNetCore.CAP.Oracle;

internal class OracleMonitoringApi : IMonitoringApi
{
    private readonly OracleOptions _options;
    private readonly string _pubName;
    private readonly string _recName;
    private readonly ISerializer _serializer;

    public OracleMonitoringApi(IOptions<OracleOptions> options, IStorageInitializer initializer, ISerializer serializer)
    {
        _serializer = serializer;
        _options = options.Value ?? throw new ArgumentNullException(nameof(options));
        _pubName = initializer.GetPublishedTableName();
        _recName = initializer.GetReceivedTableName();
    }

    public async Task<StatisticsDto> GetStatisticsAsync()
    {
        var sql = $@"
SELECT
(
    SELECT COUNT(""Id"") FROM {_pubName} WHERE ""StatusName"" = N'Succeeded'
) AS PublishedSucceeded,
(
    SELECT COUNT(""Id"") FROM {_recName} WHERE ""StatusName"" = N'Succeeded'
) AS ReceivedSucceeded,
(
    SELECT COUNT(""Id"") FROM {_pubName} WHERE ""StatusName"" = N'Failed'
) AS PublishedFailed,
(
    SELECT COUNT(""Id"") FROM {_recName} WHERE ""StatusName"" = N'Failed'
) AS ReceivedFailed,
(
    SELECT COUNT(""Id"") FROM {_pubName} WHERE ""StatusName"" = N'Delayed'
) AS PublishedDelayed
FROM DUAL";

        await using var connection = new OracleConnection(_options.ConnectionString);
        var statistics = await connection.ExecuteReaderAsync(sql, async reader =>
        {
            var statisticsDto = new StatisticsDto();

            while (await reader.ReadAsync().ConfigureAwait(false))
            {
                statisticsDto.PublishedSucceeded = reader.GetInt32Value(0);
                statisticsDto.ReceivedSucceeded = reader.GetInt32Value(1);
                statisticsDto.PublishedFailed = reader.GetInt32Value(2);
                statisticsDto.ReceivedFailed = reader.GetInt32Value(3);
                statisticsDto.PublishedDelayed = reader.GetInt32Value(4);
            }

            return statisticsDto;
        }).ConfigureAwait(false);

        return statistics;
    }

    public async Task<IDictionary<DateTime, int>> HourlyFailedJobs(MessageType type)
    {
        var tableName = type == MessageType.Publish ? _pubName : _recName;
        return await GetHourlyTimelineStats(tableName, nameof(StatusName.Failed)).ConfigureAwait(false);
    }

    public async Task<IDictionary<DateTime, int>> HourlySucceededJobs(MessageType type)
    {
        var tableName = type == MessageType.Publish ? _pubName : _recName;
        return await GetHourlyTimelineStats(tableName, nameof(StatusName.Succeeded)).ConfigureAwait(false);
    }

    public async Task<PagedQueryResult<MessageDto>> GetMessagesAsync(MessageQueryDto queryDto)
    {
        var tableName = queryDto.MessageType == MessageType.Publish ? _pubName : _recName;
        var where = string.Empty;
        if (!string.IsNullOrEmpty(queryDto.StatusName)) where += @" AND ""StatusName""=:StatusName";

        if (!string.IsNullOrEmpty(queryDto.Name)) where += @" AND ""Name""=:Name";

        if (!string.IsNullOrEmpty(queryDto.Group)) where += @" AND ""Group""=:Group";

        // NCLOB 上 LIKE 不稳定，改用 DBMS_LOB.INSTR
        if (!string.IsNullOrEmpty(queryDto.Content)) where += @" AND DBMS_LOB.INSTR(""Content"", :Content) > 0";

        var offset = queryDto.CurrentPage * queryDto.PageSize;
        var limit = queryDto.PageSize;
        // OFFSET/FETCH 不宜使用绑定变量
        var sqlQuery =
            $@"SELECT * FROM {tableName} WHERE 1=1 {where} ORDER BY ""Added"" DESC OFFSET {offset} ROWS FETCH NEXT {limit} ROWS ONLY";

        var sqlParams = new List<object>();
        if (!string.IsNullOrEmpty(queryDto.StatusName))
            sqlParams.Add(new OracleParameter("StatusName", queryDto.StatusName));
        if (!string.IsNullOrEmpty(queryDto.Group))
            sqlParams.Add(new OracleParameter("Group", queryDto.Group));
        if (!string.IsNullOrEmpty(queryDto.Name))
            sqlParams.Add(new OracleParameter("Name", queryDto.Name));
        if (!string.IsNullOrEmpty(queryDto.Content))
            sqlParams.Add(new OracleParameter("Content", queryDto.Content));

        await using var connection = new OracleConnection(_options.ConnectionString);

        var count = await connection.ExecuteScalarAsync<int>(
            $@"SELECT COUNT(1) FROM {tableName} WHERE 1=1 {where}",
            sqlParams.ToArray()).ConfigureAwait(false);

        var items = await connection.ExecuteReaderAsync(sqlQuery, async reader =>
        {
            var messages = new List<MessageDto>();

            while (await reader.ReadAsync().ConfigureAwait(false))
            {
                var index = 0;
                messages.Add(new MessageDto
                {
                    Id = reader.GetInt64Value(index++).ToString(),
                    Version = reader.GetTextValue(index++),
                    Name = reader.GetTextValue(index++),
                    Group = queryDto.MessageType == MessageType.Subscribe ? reader.GetTextValue(index++) : default,
                    Content = reader.GetTextValue(index++),
                    Retries = reader.GetInt32Value(index++),
                    Added = reader.GetDateTime(index++),
                    ExpiresAt = reader.IsDBNull(index++) ? null : reader.GetDateTime(index - 1),
                    StatusName = reader.GetTextValue(index)
                });
            }

            return messages;
        }, sqlParams: sqlParams.ToArray()).ConfigureAwait(false);

        return new PagedQueryResult<MessageDto>
            { Items = items, PageIndex = queryDto.CurrentPage, PageSize = queryDto.PageSize, Totals = count };
    }

    public ValueTask<int> PublishedFailedCount()
    {
        return GetNumberOfMessage(_pubName, nameof(StatusName.Failed));
    }

    public ValueTask<int> PublishedSucceededCount()
    {
        return GetNumberOfMessage(_pubName, nameof(StatusName.Succeeded));
    }

    public ValueTask<int> ReceivedFailedCount()
    {
        return GetNumberOfMessage(_recName, nameof(StatusName.Failed));
    }

    public ValueTask<int> ReceivedSucceededCount()
    {
        return GetNumberOfMessage(_recName, nameof(StatusName.Succeeded));
    }

    public async Task<MediumMessage?> GetPublishedMessageAsync(long id)
    {
        return await GetMessageAsync(_pubName, id).ConfigureAwait(false);
    }

    public async Task<MediumMessage?> GetReceivedMessageAsync(long id)
    {
        return await GetMessageAsync(_recName, id).ConfigureAwait(false);
    }

    private async ValueTask<int> GetNumberOfMessage(string tableName, string statusName)
    {
        var sqlQuery = $@"SELECT COUNT(""Id"") FROM {tableName} WHERE ""StatusName"" = :State";
        await using var connection = new OracleConnection(_options.ConnectionString);
        return await connection.ExecuteScalarAsync<int>(sqlQuery, new OracleParameter("State", statusName))
            .ConfigureAwait(false);
    }

    private Task<Dictionary<DateTime, int>> GetHourlyTimelineStats(string tableName, string statusName)
    {
        var endDate = DateTime.Now;
        var dates = new List<DateTime>();
        for (var i = 0; i < 24; i++)
        {
            dates.Add(endDate);
            endDate = endDate.AddHours(-1);
        }

        var keyMaps = dates.ToDictionary(x => x.ToString("yyyy-MM-dd-HH"), x => x);

        return GetTimelineStats(tableName, statusName, keyMaps);
    }

    private async Task<Dictionary<DateTime, int>> GetTimelineStats(
        string tableName,
        string statusName,
        IDictionary<string, DateTime> keyMaps)
    {
        var sqlQuery = $@"
SELECT Aggr.""Key"", Aggr.""Count""
FROM (
         SELECT TO_CHAR(""Added"", 'YYYY-MM-DD-HH24') AS ""Key"",
                COUNT(""Id"") AS ""Count""
         FROM {tableName}
         WHERE ""StatusName"" = :StatusName
         GROUP BY TO_CHAR(""Added"", 'YYYY-MM-DD-HH24')
     ) Aggr
WHERE Aggr.""Key"" >= :MinKey
  AND Aggr.""Key"" <= :MaxKey";

        object[] sqlParams =
        {
            new OracleParameter("StatusName", statusName),
            new OracleParameter("MinKey", keyMaps.Keys.Min()),
            new OracleParameter("MaxKey", keyMaps.Keys.Max())
        };

        Dictionary<string, int> valuesMap;
        await using (var connection = new OracleConnection(_options.ConnectionString))
        {
            valuesMap = await connection.ExecuteReaderAsync(sqlQuery, async reader =>
            {
                var dictionary = new Dictionary<string, int>();

                while (await reader.ReadAsync().ConfigureAwait(false))
                {
                    dictionary.Add(reader.GetTextValue(0), reader.GetInt32Value(1));
                }

                return dictionary;
            }, sqlParams: sqlParams).ConfigureAwait(false);
        }

        foreach (var key in keyMaps.Keys)
        {
            if (!valuesMap.ContainsKey(key))
                valuesMap.Add(key, 0);
        }

        var result = new Dictionary<DateTime, int>();
        for (var i = 0; i < keyMaps.Count; i++)
        {
            var value = valuesMap[keyMaps.ElementAt(i).Key];
            result.Add(keyMaps.ElementAt(i).Value, value);
        }

        return result;
    }

    private async Task<MediumMessage?> GetMessageAsync(string tableName, long id)
    {
        var sql =
            $@"SELECT ""Id"" as DbId, ""Content"",""Added"",""ExpiresAt"",""Retries"" FROM {tableName} WHERE ""Id""={id}";

        await using var connection = new OracleConnection(_options.ConnectionString);
        var mediumMessage = await connection.ExecuteReaderAsync(sql, async reader =>
        {
            MediumMessage? message = null;

            while (await reader.ReadAsync().ConfigureAwait(false))
            {
                message = new MediumMessage
                {
                    DbId = reader.GetInt64Value(0).ToString(),
                    Origin = _serializer.Deserialize(reader.GetTextValue(1))!,
                    Content = reader.GetTextValue(1),
                    Added = reader.GetDateTime(2),
                    ExpiresAt = reader.IsDBNull(3) ? null : reader.GetDateTime(3),
                    Retries = reader.GetInt32Value(4)
                };
            }

            return message;
        }).ConfigureAwait(false);

        return mediumMessage;
    }
}
