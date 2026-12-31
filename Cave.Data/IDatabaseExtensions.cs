using System;
using System.Collections.Generic;

namespace Cave.Data;

/// <summary>Provides extensions to the <see cref="IDatabase"/> interface.</summary>
public static class IDatabaseExtensions
{
    #region Public Methods

    /// <summary>Creates a new table with the specified layout.</summary>
    /// <typeparam name="TStruct">Row structure type.</typeparam>
    /// <param name="database">The database to create the table at.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="flags">Flags for table creation.</param>
    /// <param name="excludedFields">Fields at <typeparamref name="TStruct"/> to be excluded.</param>
    /// <returns>Returns an <see cref="ITable{TStruct}"/> instance for the specified table.</returns>
    public static ITable<TStruct> CreateTable<TStruct>(this IDatabase database, string? tableName = null, TableFlags flags = default, params string[] excludedFields)
        where TStruct : struct
    {
        if (database == null)
        {
            throw new ArgumentNullException(nameof(database));
        }

        var layout = RowLayout.CreateTyped(typeof(TStruct), tableName, database.Storage, excludedFields);
        var table = database.CreateTable(layout, flags);
        return new Table<TStruct>(table);
    }

    /// <summary>Creates a new table with the specified layout.</summary>
    /// <typeparam name="TKey">Key identifier type.</typeparam>
    /// <typeparam name="TStruct">Row structure type.</typeparam>
    /// <param name="database">The database to create the table at.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="flags">Flags for table creation.</param>
    /// <param name="excludedFields">Fields at <typeparamref name="TStruct"/> to be excluded.</param>
    /// <returns>Returns an <see cref="ITable{TKey, TStruct}"/> instance for the specified table.</returns>
    public static ITable<TKey, TStruct> CreateTable<TKey, TStruct>(this IDatabase database, string? tableName = null, TableFlags flags = default, params string[] excludedFields)
        where TKey : IComparable<TKey>
        where TStruct : struct
    {
        if (database == null)
        {
            throw new ArgumentNullException(nameof(database));
        }

        var layout = RowLayout.CreateTyped(typeof(TStruct), tableName, database.Storage, excludedFields);
        var table = database.CreateTable(layout, flags);
        return new Table<TKey, TStruct>(table);
    }

    /// <summary>Provides a csharp interface generator.</summary>
    /// <param name="database">The database to generate code for.</param>
    /// <param name="className">The class name for the database interface.</param>
    /// <returns>Returns a new <see cref="DatabaseInterfaceGenerator"/> instance.</returns>
    public static DatabaseInterfaceGenerator GenerateInterface(this IDatabase database, string className) =>
        new(database, className);

    /// <summary>Provides a csharp interface generator.</summary>
    /// <param name="database">The database to generate code for.</param>
    /// <param name="className">The class name for the database interface.</param>
    /// <param name="nameSpace">The namespace to use for all classes.</param>
    /// <returns>Returns a new <see cref="DatabaseInterfaceGenerator"/> instance.</returns>
    public static DatabaseInterfaceGenerator GenerateInterface(this IDatabase database, string? className = null, string? nameSpace = null) =>
        new(database, className, nameSpace);

    /// <summary>Opens or creates the table with the specified type.</summary>
    /// <typeparam name="TStruct">Row structure type.</typeparam>
    /// <param name="database">The database instance.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="flags">Flags for table loading.</param>
    /// <param name="excludedFields">Fields at <typeparamref name="TStruct"/> to be excluded.</param>
    /// <returns>Returns an <see cref="ITable{TValue}"/> instance for the specified table.</returns>
    public static ITable<TStruct> GetTable<TStruct>(this IDatabase database, string? tableName = null, TableFlags flags = default, params string[] excludedFields)
        where TStruct : struct
    {
        if (database == null)
        {
            throw new ArgumentNullException(nameof(database));
        }

        var layout = RowLayout.CreateTyped(typeof(TStruct), tableName, database.Storage, excludedFields);
        if (flags.HasFlag(TableFlags.IgnoreMissingFields))
        {
            return new Table<TStruct>(database.GetTable(tableName ?? layout.Name, flags));
        }

        var table = database.GetTable(layout, flags);
        return new Table<TStruct>(table);
    }

    /// <summary>Opens or creates the table with the specified type.</summary>
    /// <typeparam name="TStruct">Row structure type.</typeparam>
    /// <param name="database">The database instance.</param>
    /// <param name="table">The table to load.</param>
    /// <param name="flags">Flags for table loading.</param>
    /// <param name="excludedFields">Fields at <typeparamref name="TStruct"/> to be excluded.</param>
    public static void GetTable<TStruct>(this IDatabase database, out ITable<TStruct> table, TableFlags flags = default, params string[] excludedFields)
        where TStruct : struct
    {
        if (database == null) throw new ArgumentNullException(nameof(database));
        table = GetTable<TStruct>(database, null, flags, excludedFields);
    }

    /// <summary>Creates a new table with the specified layout.</summary>
    /// <typeparam name="TKey">Key identifier type.</typeparam>
    /// <typeparam name="TStruct">Row structure type.</typeparam>
    /// <param name="database">The database instance.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="flags">Flags for table loading.</param>
    /// <param name="excludedFields">Fields at <typeparamref name="TStruct"/> to be excluded.</param>
    /// <returns>Returns an <see cref="ITable{TKey, TValue}"/> instance for the specified table.</returns>
    public static ITable<TKey, TStruct> GetTable<TKey, TStruct>(this IDatabase database, string? tableName = null, TableFlags flags = default, params string[] excludedFields)
        where TKey : IComparable<TKey>
        where TStruct : struct
    {
        if (database == null)
        {
            throw new ArgumentNullException(nameof(database));
        }

        var layout = RowLayout.CreateTyped(typeof(TStruct), tableName, database.Storage, excludedFields);
        if (flags.HasFlag(TableFlags.IgnoreMissingFields))
        {
            return new Table<TKey, TStruct>(database.GetTable(tableName ?? layout.Name, flags));
        }

        var table = database.GetTable(layout, flags);
        return new Table<TKey, TStruct>(table);
    }

    /// <summary>Opens or creates the table with the specified type.</summary>
    /// <typeparam name="TKey">Key identifier type.</typeparam>
    /// <typeparam name="TStruct">Row structure type.</typeparam>
    /// <param name="database">The database instance.</param>
    /// <param name="table">The table to load.</param>
    /// <param name="flags">Flags for table loading.</param>
    /// <param name="excludedFields">Fields at <typeparamref name="TStruct"/> to be excluded.</param>
    public static void GetTable<TKey, TStruct>(this IDatabase database, out ITable<TKey, TStruct> table, TableFlags flags = default, params string[] excludedFields)
        where TKey : IComparable<TKey>
        where TStruct : struct
    {
        if (database == null) throw new ArgumentNullException(nameof(database));
        table = GetTable<TKey, TStruct>(database, null, flags, excludedFields);
    }

    /// <summary>Gets view names separately from the database's table names.</summary>
    /// <param name="database">The database to query.</param>
    /// <returns>The view names, or an empty array if the database does not support views.</returns>
    public static string[] GetViewNames(this IDatabase database) => database switch
    {
        null => throw new ArgumentNullException(nameof(database)),
        Sql.SqlDatabase sql => sql.GetViewNames(),
        CachedDatabase cached => cached.GetViewNames(),
        _ => [],
    };

    /// <summary>Copies the whole database into a new <see cref="MemoryDatabase"/> instance.</summary>
    /// <param name="source">The database to copy.</param>
    /// <param name="predicate">A function to filter which tables to copy. If <c>null</c>, all tables are copied.</param>
    /// <param name="storage">The memory storage to create the new database at. If <c>null</c> a new <see cref="MemoryStorage"/> instance is created.</param>
    /// <param name="databaseName">The name of the new database. If <c>null</c> the name of the <paramref name="source"/> database is used.</param>
    /// <returns>Returns a new <see cref="MemoryDatabase"/> instance containing all tables and rows of the <paramref name="source"/> database.</returns>
    public static MemoryDatabase ToMemory(this IDatabase source, Func<ITable, bool>? predicate = null, MemoryStorage? storage = null, string? databaseName = null)
    {
        if (source == null)
        {
            throw new ArgumentNullException(nameof(source));
        }

        storage ??= new();
        databaseName ??= source.Name;
        var db = (MemoryDatabase)storage.CreateDatabase(databaseName);
        foreach (var table in source)
        {
            if (predicate == null || predicate(table))
            {
                table.ToMemory(db);
            }
        }

        return db;
    }

    /// <summary>Creates an <see cref="IEnumerator{ITable}"/> for the specified <paramref name="database"/>.</summary>
    /// <param name="database">Database to iterate</param>
    /// <param name="flags">Table flags</param>
    /// <returns>Returns a new <see cref="IEnumerator{ITable}"/> instance</returns>
    public static IEnumerator<ITable> GetTableEnumerator(this IDatabase database, TableFlags flags = TableFlags.None)
    {
        foreach (var tableName in database.TableNames)
        {
            yield return database.GetTable(tableName, flags);
        }
    }

    /// <summary>Creates an <see cref="IEnumerable{ITable}"/> for the specified <paramref name="database"/>.</summary>
    /// <param name="database">Database to iterate</param>
    /// <param name="flags">Table flags</param>
    /// <returns>Returns a new <see cref="IEnumerable{ITable}"/> instance</returns>
    public static IEnumerable<ITable> GetTables(this IDatabase database, TableFlags flags = TableFlags.None)
    {
        foreach (var tableName in database.TableNames)
        {
            yield return database.GetTable(tableName, flags);
        }
    }

    /// <summary>Reads a whole table into memory.</summary>
    /// <param name="database">The database instance.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="flags">Flags for table.</param>
    /// <param name="excludedFields">Fields at <typeparamref name="TStruct"/> to be excluded.</param>
    /// <returns>Returns a new <see cref="IList{TStruct}"/> instance containing all rows of the table.</returns>
    /// <typeparam name="TStruct">Row structure.</typeparam>
    public static IList<TStruct> ReadTable<TStruct>(this IDatabase database, string? tableName = null, TableFlags flags = default,
        params string[] excludedFields)
        where TStruct : struct
    {
        if (database == null)
        {
            throw new ArgumentNullException(nameof(database));
        }

        var table = GetTable<TStruct>(database, tableName, flags, excludedFields);
        return table.GetStructs();
    }

    /// <summary>Reads a whole table into memory.</summary>
    /// <param name="database">The database instance.</param>
    /// <param name="tableName">The name of the table.</param>
    /// <param name="flags">Flags for table.</param>
    /// <param name="excludedFields">Fields at <typeparamref name="TStruct"/> to be excluded.</param>
    /// <returns>Returns a new <see cref="IDictionary{TKey, TValue}"/> instance containing all rows of the table.</returns>
    /// <typeparam name="TKey">Identifier field type.</typeparam>
    /// <typeparam name="TStruct">Row structure.</typeparam>
    public static IDictionary<TKey, TStruct> ReadTable<TKey, TStruct>(this IDatabase database, string? tableName = null, TableFlags flags = default, params string[] excludedFields)
        where TKey : IComparable<TKey>
        where TStruct : struct
    {
        if (database == null)
        {
            throw new ArgumentNullException(nameof(database));
        }

        var table = GetTable<TKey, TStruct>(database, tableName, flags, excludedFields);
        return table.GetDictionary();
    }

    #endregion Public Methods
}
