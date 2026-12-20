using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using FastTests.Voron.FixedSize;
using Raven.Server.Utils;
using Sparrow.Server;
using Sparrow.Threading;
using Tests.Infrastructure;
using Voron;
using Voron.Data.BTrees;
using Voron.Data.Lookups;
using Voron.Data.Tables;
using Voron.Impl.Compaction;
using Xunit;

namespace FastTests.Voron.Compaction
{
    public class StorageCompactionTests : StorageTest
    {
        public StorageCompactionTests(ITestOutputHelper output) : base(output)
        {
            IOExtensions.DeleteDirectory(DataDir);

            var compactedData = Path.Combine(DataDir, "Compacted");
            IOExtensions.DeleteDirectory(compactedData);
        }

        [RavenTheory(RavenTestCategory.Voron)]
        [InlineDataWithRandomSeed(250)]
        [InlineDataWithRandomSeed(500)]
        [InlineDataWithRandomSeed(1000)]
        public unsafe void ShouldPreserveTables(int entries, int seed)
        {
            // Create random docs to check everything is preserved
            using (var allocator = new ByteStringContext(SharedMultipleUseFlag.None))
            {
                var create = new Dictionary<Slice, long>();
                var delete = new List<Slice>();
                var r = new Random(seed);

                for (var i = 0; i < entries; i++)
                {
                    Slice key;
                    Slice.From(allocator, "test" + i, out key);

                    create.Add(key, r.Next());

                    if (r.NextDouble() < 0.5)
                    {
                        delete.Add(key);
                    }
                }

                // Create the schema
                var schema = new TableSchema()
                    .DefineKey(new TableSchema.IndexDef
                    {
                        StartIndex = 0,
                        Count = 1,
                        IsGlobal = false
                    });

                using (var env = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(DataDir)))
                {
                    // Create table in the environment
                    using (var tx = env.WriteTransaction())
                    {
                        schema.Create(tx, "test", 16);
                        var table = tx.OpenTable(schema, "test");

                        foreach (var entry in create)
                        {
                            var value = entry.Value;

                            table.Set(new TableValueBuilder
                            {
                                entry.Key,
                                value
                            });
                        }

                        tx.Commit();
                    }

                    using (var tx = env.ReadTransaction())
                    {
                        var table = tx.OpenTable(schema, "test");
                        Assert.Equal(table.NumberOfEntries, entries);
                    }

                    // Delete some of the entries (this is so that compaction makes sense)
                    using (var tx = env.WriteTransaction())
                    {
                        var table = tx.OpenTable(schema, "test");

                        foreach (var entry in delete)
                        {
                            table.DeleteByKey(entry);
                        }

                        tx.Commit();
                    }
                }

                var compactedData = Path.Combine(DataDir, "Compacted");
                StorageCompaction.Execute(StorageEnvironmentOptions.ForPathForTests(DataDir),
                    (StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)
                    StorageEnvironmentOptions.ForPathForTests(compactedData));

                using (var compacted = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(compactedData)))
                {
                    using (var tx = compacted.ReadTransaction())
                    {
                        var table = tx.OpenTable(schema, "test");

                        foreach (var entry in create)
                        {
                            TableValueReader reader;
                            var hasValue = table.ReadByKey(entry.Key, out reader);

                            if (delete.Contains(entry.Key))
                            {
                                // This key should not be here
                                Assert.False(hasValue);
                            }
                            else
                            {
                                // This key should be there
                                Assert.True(hasValue);

                                // Data should be the same
                                int size;
                                byte* ptr = reader.Read(0, out size);
                                Slice current;
                                using (Slice.External(allocator, ptr, size, out current))
                                    Assert.True(SliceComparer.Equals(current, entry.Key));

                                ptr = reader.Read(1, out size);
                                Assert.Equal(entry.Value, *(long*) ptr);
                            }
                        }

                        tx.Commit();
                    }
                }
            }
        }

        [RavenTheory(RavenTestCategory.Voron)]
        [InlineData(16)]
        [InlineData(10_000)]
        public unsafe void ShouldPreserveTablesIndexedOnlyByFixedSizeKeys(int valueSize)
        {
            long[] keys = [-3, -2, -1, 0, 1, 2, 3];

            using var allocator = new ByteStringContext(SharedMultipleUseFlag.None);
            Slice.From(allocator, "ByNumber", ByteStringType.Immutable, out var indexName);
            var index = new TableSchema.FixedSizeKeyIndexDef { Name = indexName, StartIndex = 0, IsGlobal = false };
            var schema = new TableSchema().DefineFixedSizeIndex(index);

            using (var env = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(DataDir)))
            using (var tx = env.WriteTransaction())
            {
                schema.Create(tx, "test", 16);
                var table = tx.OpenTable(schema, "test");
                foreach (var key in keys)
                {
                    using (Slice.From(allocator, new string('x', valueSize), out var value))
                        table.Insert(new TableValueBuilder { BinaryPrimitives.ReverseEndianness(key), value });
                }
                tx.Commit();
            }

            var compactedData = Path.Combine(DataDir, "Compacted");
            var compactedOptions = (StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)StorageEnvironmentOptions.ForPathForTests(compactedData);
            compactedOptions.MaxScratchBufferSize = 32 * 1024;
            StorageCompaction.Execute(StorageEnvironmentOptions.ForPathForTests(DataDir), compactedOptions);

            using (var compacted = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(compactedData)))
            using (var tx = compacted.ReadTransaction())
            {
                var table = tx.OpenTable(schema, "test");
                var copied = new List<long>();
                foreach (var reader in table.SeekForwardFrom(index, long.MinValue, 0))
                {
                    copied.Add(index.GetValue(reader));
                    reader.Read(1, out var size);
                    Assert.Equal(valueSize, size);
                }

                Assert.Equal(keys, copied);
                Assert.Equal(keys.Length, table.NumberOfEntries);
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public unsafe void ShouldPreserveFixedSizeTreesNestedInTreesWithOtherKindsOfValues()
        {
            const long count = 5000;

            using (var env = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(DataDir)))
            using (var tx = env.WriteTransaction())
            {
                var tree = tx.CreateTree("parent");
                var fst = tree.FixedTreeFor("numbers", sizeof(long));
                for (long i = 0; i < count; i++)
                    fst.Add(i, BitConverter.GetBytes(i * 7));
                tree.MultiAdd("multi", "a");
                tree.MultiAdd("multi", "b");
                tx.Commit();
            }

            var compactedData = Path.Combine(DataDir, "Compacted");
            StorageCompaction.Execute(StorageEnvironmentOptions.ForPathForTests(DataDir),
                (StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)StorageEnvironmentOptions.ForPathForTests(compactedData));

            using (var compacted = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(compactedData)))
            using (var tx = compacted.ReadTransaction())
            {
                var tree = tx.ReadTree("parent");
                var fst = tree.FixedTreeFor("numbers", sizeof(long));
                Assert.Equal(count, fst.NumberOfEntries);
                for (long i = 0; i < count; i++)
                {
                    using (fst.Read(i, out var value))
                    {
                        Assert.True(value.HasValue);
                        Assert.Equal(i * 7, *(long*)value.Content.Ptr);
                    }
                }

                using (Slice.From(tx.Allocator, "multi", out var multi))
                    Assert.Equal(2, tree.MultiCount(multi));
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void ShouldPreserveValuesThatStartLikeFixedSizeTreeHeaders()
        {
            var embeddedLike = BitConverter.GetBytes(2L);
            var largeLike = new byte[32];
            largeLike[0] = 3;

            using (var env = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(DataDir)))
            using (var tx = env.WriteTransaction())
            {
                var tree = tx.CreateTree("parent");
                tree.FixedTreeFor("numbers", sizeof(long)).Add(1, BitConverter.GetBytes(7L));
                tree.Add("embedded-like", embeddedLike);
                tree.Add("large-like", largeLike);
                tx.Commit();
            }

            var compactedData = Path.Combine(DataDir, "Compacted");
            StorageCompaction.Execute(StorageEnvironmentOptions.ForPathForTests(DataDir),
                (StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)StorageEnvironmentOptions.ForPathForTests(compactedData));

            using (var compacted = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(compactedData)))
            using (var tx = compacted.ReadTransaction())
            {
                var tree = tx.ReadTree("parent");
                Assert.Equal(embeddedLike, tree.Read("embedded-like")?.Reader.AsSpan().ToArray());
                Assert.Equal(largeLike, tree.Read("large-like")?.Reader.AsSpan().ToArray());
                Assert.Equal(1, tree.FixedTreeFor("numbers", sizeof(long)).NumberOfEntries);
            }
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void ShouldRefuseTreesHoldingLookups()
        {
            using (var env = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(DataDir)))
            using (var tx = env.WriteTransaction())
            {
                var tree = tx.CreateTree("parent");
                using (Slice.From(tx.Allocator, "numbers", out var name))
                    tree.LookupFor<Int64LookupKey>(name).Add(1, 3);
                tx.Commit();
            }

            Assert.Throws<InvalidOperationException>(() => StorageCompaction.Execute(StorageEnvironmentOptions.ForPathForTests(DataDir),
                (StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)StorageEnvironmentOptions.ForPathForTests(Path.Combine(DataDir, "Compacted"))));
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void ShouldRefuseCompressedTreesHoldingFixedSizeTrees()
        {
            using (var env = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(DataDir)))
            using (var tx = env.WriteTransaction())
            {
                var fst = tx.CreateTree("parent", flags: TreeFlags.LeafsCompressed).FixedTreeFor("numbers", sizeof(long));
                for (long i = 0; i < 2000; i++)
                    fst.Add(i, BitConverter.GetBytes(i * 7));
                tx.Commit();
            }

            Assert.Throws<InvalidOperationException>(() => StorageCompaction.Execute(StorageEnvironmentOptions.ForPathForTests(DataDir),
                (StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)StorageEnvironmentOptions.ForPathForTests(Path.Combine(DataDir, "Compacted"))));
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void CannotCompactStorageIfIncrementalBackupEnabled()
        {
            var envOptions = StorageEnvironmentOptions.ForPathForTests(DataDir);
            envOptions.IncrementalBackupEnabled = true;
            using (var env = new StorageEnvironment(envOptions))
            {
                using (var tx = env.WriteTransaction())
                {
                    var tree = tx.CreateTree( "records");

                    tree.Add("record/1", new byte[9]);
                    tree.Add("record/2", new byte[9]);

                    tx.Commit();
                }
            }

            var srcOptions = StorageEnvironmentOptions.ForPathForTests(DataDir);
            srcOptions.IncrementalBackupEnabled = true;

            var invalidOperationException = Assert.Throws<InvalidOperationException>(() => StorageCompaction.Execute(srcOptions,
                (StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)StorageEnvironmentOptions.ForPathForTests(Path.Combine(DataDir, "Compacted"))));

            Assert.Equal(StorageCompaction.CannotCompactBecauseOfIncrementalBackup, invalidOperationException.Message);
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void ShouldDeleteCurrentJournalEvenThoughItHasAvailableSpace()
        {
            using (var env = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(DataDir)))
            {
                using (var tx = env.WriteTransaction())
                {
                    var tree = tx.CreateTree( "fruits");

                    tree.Add("apple", new byte[123]);
                    tree.Add("orange", new byte[99]);

                    tx.Commit();
                }
            }

            var compactedData = Path.Combine(DataDir, "Compacted");
            StorageCompaction.Execute(StorageEnvironmentOptions.ForPathForTests(DataDir), 
                (StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)StorageEnvironmentOptions.ForPathForTests(compactedData));

            var compactedDir = new DirectoryInfo(compactedData);

            var journalsAfterCompaction = compactedDir.GetFiles("*.journal").Select(x => x.Name).ToList();

            Assert.Equal(0, journalsAfterCompaction.Count);

            // ensure it can write more data

            using (var compacted = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(compactedData)))
            {
                using (var tx = compacted.WriteTransaction())
                {
                    var tree = tx.CreateTree( "fruits");

                    tree.Add("peach", new byte[144]);
                }
            }
        }

        [RavenFact(RavenTestCategory.Voron, Skip = "RavenDB-8715, change when report format is finalized")]
        public void ShouldReportProgress()
        {
            using (var env = new StorageEnvironment(StorageEnvironmentOptions.ForPathForTests(DataDir)))
            {
                using (var tx = env.WriteTransaction())
                {
                    var tree = tx.CreateTree( "fruits");

                    tree.Add("apple", new byte[123]);
                    tree.Add("orange", new byte[99]);

                    var tree2 = tx.CreateTree( "vegetables");

                    tree2.Add("carrot", new byte[123]);
                    tree2.Add("potato", new byte[99]);

                    var tree3 = tx.CreateTree(  "multi");

                    tree3.MultiAdd("fruits", "apple");
                    tree3.MultiAdd("fruits", "orange");


                    tree3.MultiAdd("vegetables", "carrot");
                    tree3.MultiAdd("vegetables", "carrot");

                    tx.Commit();
                }
            }

            var progressReport = new List<string>();

            StorageCompaction.Execute(StorageEnvironmentOptions.ForPathForTests(DataDir), 
                (StorageEnvironmentOptions.DirectoryStorageEnvironmentOptions)StorageEnvironmentOptions.ForPathForTests(Path.Combine(DataDir, "Compacted")),
                x => progressReport.Add($"{x.Message} ({x.TreeName} - {x.TreeProgress}/{x.TreeTotal}). Copied {x.GlobalProgress} of {x.GlobalTotal} trees."));

            Assert.NotEmpty(progressReport);
            var lines = new[]
            {
                "Copying variable size tree ($Database-Metadata - 0/2). Copied 0 of 4 trees.",
                "Copied variable size tree ($Database-Metadata - 2/2). Copied 1 of 4 trees.",
                "Copying variable size tree (fruits - 0/2). Copied 1 of 4 trees.",
                "Copied variable size tree (fruits - 2/2). Copied 2 of 4 trees.",
                "Copying variable size tree (multi - 0/2). Copied 2 of 4 trees.",
                "Copied variable size tree (multi - 2/2). Copied 3 of 4 trees.",
                "Copying variable size tree (vegetables - 0/2). Copied 3 of 4 trees.",
                "Copied variable size tree (vegetables - 2/2). Copied 4 of 4 trees."
            };
            foreach (var line in lines)
            {
                Assert.Contains(line, progressReport);
            }
        }

        public static long GetDirSize(DirectoryInfo d)
        {
            var files = d.GetFiles();
            var size = files
                .Sum(x =>
                {
                    try
                    {
                        return x.Length;
                    }
                    catch (IOException)
                    {
                        // we may have temp files that were removed in the meantime
                        return 0;
                    }
                });

            var directories = d.GetDirectories();
            size += directories.Sum(x => GetDirSize(x));

            return size;
        }
    }
}
