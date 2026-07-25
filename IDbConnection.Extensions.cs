// Copyright (c) .NET Core Community. All rights reserved.
// Licensed under the MIT License. See License.txt in the project root for license information.

using System;
using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using Oracle.ManagedDataAccess.Client;

namespace DotNetCore.CAP.Oracle;

internal static class DbConnectionExtensions
{
    // Oracle TIMESTAMP cannot store DateTime.MinValue (year 1).
    public static readonly DateTime OracleEpoch = new(1970, 1, 1);

    public static async Task<int> ExecuteNonQueryAsync(this DbConnection connection, string sql,
        DbTransaction? transaction = null, params object[] sqlParams)
    {
        if (connection.State == ConnectionState.Closed) await connection.OpenAsync().ConfigureAwait(false);

        var command = CreateCommand(connection, sql, transaction, sqlParams);
        await using var _ = command.ConfigureAwait(false);
        return await command.ExecuteNonQueryAsync().ConfigureAwait(false);
    }

    public static async Task<T> ExecuteReaderAsync<T>(this DbConnection connection, string sql,
        Func<DbDataReader, Task<T>>? readerFunc, DbTransaction? transaction = null, params object[] sqlParams)
    {
        if (connection.State == ConnectionState.Closed) await connection.OpenAsync().ConfigureAwait(false);

        var command = CreateCommand(connection, sql, transaction, sqlParams);
        await using var _ = command.ConfigureAwait(false);
        await using var reader = await command.ExecuteReaderAsync().ConfigureAwait(false);

        T result = default!;
        if (readerFunc != null) result = await readerFunc(reader).ConfigureAwait(false);

        return result;
    }

    public static async Task<T> ExecuteScalarAsync<T>(this DbConnection connection, string sql,
        params object[] sqlParams)
    {
        if (connection.State == ConnectionState.Closed) await connection.OpenAsync().ConfigureAwait(false);

        var command = CreateCommand(connection, sql, null, sqlParams);
        await using var _ = command.ConfigureAwait(false);
        var objValue = await command.ExecuteScalarAsync().ConfigureAwait(false);

        if (objValue == null || objValue == DBNull.Value) return default!;

        return (T)Convert.ChangeType(objValue, typeof(T));
    }

    public static OracleParameter CreateClobParameter(string name, string? value)
    {
        return new OracleParameter(name, OracleDbType.NClob)
        {
            Value = string.IsNullOrEmpty(value) ? DBNull.Value : value
        };
    }

    public static long GetInt64Value(this DbDataReader reader, int ordinal)
    {
        return Convert.ToInt64(reader.GetValue(ordinal));
    }

    public static int GetInt32Value(this DbDataReader reader, int ordinal)
    {
        return Convert.ToInt32(reader.GetValue(ordinal));
    }

    public static string GetTextValue(this DbDataReader reader, int ordinal)
    {
        if (reader.IsDBNull(ordinal)) return string.Empty;
        return Convert.ToString(reader.GetValue(ordinal)) ?? string.Empty;
    }

    private static DbCommand CreateCommand(DbConnection connection, string sql, DbTransaction? transaction,
        object[] sqlParams)
    {
        var command = connection.CreateCommand();
        command.CommandType = CommandType.Text;
        command.CommandText = sql;

        // Oracle defaults to positional binding; CAP SQL uses named parameters.
        if (command is OracleCommand oracleCommand)
            oracleCommand.BindByName = true;

        foreach (var param in sqlParams)
        {
            command.Parameters.Add(param);
        }

        if (transaction != null) command.Transaction = transaction;

        return command;
    }
}
