using System;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace FastTests.Server.Documents.Indexing.MapReduce;

public class MapReduceLargeResults(ITestOutputHelper output) : RavenTestBase(output)
{
    private const string Company = "companies/2883";

    [RavenFact(RavenTestCategory.Indexes)]
    public async Task UpdatedOrderIsCountedOnce()
    {
        using var store = GetDocumentStore();
        await new OrdersByCompany().ExecuteAsync(store);

        // the map result ids are part of the page content, the orders of the other company set the first one
        await using (var bulk = store.BulkInsert())
        {
            for (int i = 0; i < 17298; i++)
                await bulk.StoreAsync(new Order { Company = "companies/1", Amount = 1 }, $"others/{i}");
        }
        Indexes.WaitForIndexing(store);

        // the note lengths fill the compressed page that holds the map results of the company
        var random = new Random(2883);
        var lengths = Enumerable.Range(1, 5).Select(_ => random.Next(7, 14) * 100).ToArray();
        using (var session = store.OpenAsyncSession())
        {
            for (int i = 1; i <= 5; i++)
                await session.StoreAsync(NewOrder(i, lengths[i - 1]), $"orders/{i}");
            await session.StoreAsync(new Order { Company = Company, Amount = 6 }, "orders/6");
            await session.SaveChangesAsync();
        }
        Indexes.WaitForIndexing(store);

        // orders/6 has the last map result in the page, the updates of orders/2 leave no space there for its larger version
        await UpdateNote(2, 2500);
        await UpdateNote(2, 2689);
        await UpdateNote(6, 3500);

        using (var session = store.OpenAsyncSession())
        {
            var orders = (await session.Advanced.LoadStartingWithAsync<Order>("orders/")).ToArray();
            var total = await session.Query<OrdersByCompany.Result, OrdersByCompany>().SingleAsync(x => x.Company == Company);

            // the index has each order of the company once
            Assert.Equal(orders.Length, total.Count);
            Assert.Equal(orders.Sum(x => x.Amount), total.Amount);
        }

        async Task UpdateNote(int order, int noteLength)
        {
            using (var session = store.OpenAsyncSession())
            {
                await session.StoreAsync(NewOrder(order, noteLength), $"orders/{order}");
                await session.SaveChangesAsync();
            }
            Indexes.WaitForIndexing(store);
        }

        Order NewOrder(int amount, int noteLength)
        {
            var noise = new byte[noteLength];
            random.NextBytes(noise);
            return new Order { Company = Company, Amount = amount, Note = Convert.ToBase64String(noise)[..noteLength] };
        }
    }

    private class Order
    {
        public string Company { get; set; }
        public int Amount { get; set; }
        public string Note { get; set; }
    }

    private class OrdersByCompany : AbstractIndexCreationTask<Order, OrdersByCompany.Result>
    {
        public class Result
        {
            public string Company { get; set; }
            public int Count { get; set; }
            public int Amount { get; set; }
            public string Note { get; set; }
        }

        public OrdersByCompany()
        {
            Map = orders => from order in orders select new { order.Company, Count = 1, order.Amount, order.Note };
            Reduce = results => from result in results
                group result by result.Company into g
                select new { Company = g.Key, Count = g.Sum(x => x.Count), Amount = g.Sum(x => x.Amount), Note = (string)null };
        }
    }
}
