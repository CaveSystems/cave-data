using System;
using System.IO;
using System.Linq;
using Cave;
using Cave.Data;
using Cave.Data.Sql;
using Cave.Data.Sqlite;
using NUnit.Framework;

namespace Test.Cave.Data;

[TestFixture]
public class DatabaseViewTests
{
    [Test]
    public void MemoryDatabaseHasNoViews()
    {
        var database = new MemoryStorage().CreateDatabase("db");
        Assert.IsEmpty(database.GetViewNames());
        Assert.IsEmpty(new CachedDatabase(database).GetViewNames());
    }

    [Test]
    public void ViewNamesAreExposedAsMethods()
    {
        foreach (var type in new[] { typeof(SqlDatabase), typeof(CachedDatabase), typeof(IDatabaseExtensions) })
        {
            Assert.IsNull(type.GetProperty("ViewNames"), type.Name);
            Assert.AreEqual(typeof(string[]), type.GetMethod(nameof(IDatabaseExtensions.GetViewNames))?.ReturnType, type.Name);
        }
    }

#if NET8_0
    [Test]
    public void SqliteListsTablesAndViewsSeparately()
    {
        // SqliteStorage discovers the provider among loaded assemblies.
        using var provider = new System.Data.SQLite.SQLiteConnection();
        var name = "test" + Guid.NewGuid().ToString("N");
        var path = Path.GetTempPath();
        try
        {
            using var storage = new SqliteStorage(new ConnectionString("sqlite", null, null, null, 0, path, null));
            var database = storage.CreateDatabase(name);
            storage.Execute("CREATE TABLE products (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT)", name);
            storage.Execute("CREATE INDEX product_names ON products (name)", name);
            storage.Execute("CREATE VIEW visible_products AS SELECT name FROM products", name);

            IDatabase cached = new CachedDatabase(database);
            foreach (var db in new[] { database, cached })
            {
                CollectionAssert.AreEqual(new[] { "products" }, db.TableNames);
                CollectionAssert.AreEqual(new[] { "visible_products" }, db.GetViewNames());
                Assert.IsTrue(db.HasTable("products"));
                Assert.IsFalse(db.HasTable("visible_products"));
                Assert.AreEqual("products", db.Single().Name);
            }

            storage.Execute("DROP VIEW visible_products", name);
            Assert.IsEmpty(cached.GetViewNames());
            storage.Execute("CREATE TABLE sqliteProducts (id INTEGER)", name);
            Assert.IsTrue(database.HasTable("sqliteProducts"));
        }
        finally
        {
            File.Delete(Path.Combine(path, name + ".db"));
        }
    }
#endif
}
