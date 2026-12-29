using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax;

public class CompoundFieldPlanCacheTests(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData("where City = $city and Street = 'Herzl'", SearchEngineMode = RavenSearchEngineMode.Corax)]
    [RavenData("where City = $city order by Street", SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void EmptyAndNullCityAreFoundAfterAnOrdinaryOne(Options options, string query)
    {
        using var store = StoreWithIndex(options);
        Put(store, new Order { Id = "orders/1", City = "Haifa", Street = "Herzl" });
        Put(store, new Order { Id = "orders/2", City = "", Street = "Herzl" });
        Put(store, new Order { Id = "orders/3", City = null, Street = "Herzl" });

        Assert.Equal(["orders/1"], Query(store, query, "Haifa"));
        Assert.Equal(["orders/2"], Query(store, query, ""));
        Assert.Equal(["orders/3"], Query(store, query, null));
    }

    [RavenTheory(RavenTestCategory.Querying | RavenTestCategory.Corax)]
    [RavenData(SearchEngineMode = RavenSearchEngineMode.Corax)]
    public void OrderWithoutStreetKeepsItsPlaceWhenItIsWrittenAfterTheFirstQuery(Options options)
    {
        const string query = "where City = $city order by Street nulls last";

        using var store = StoreWithIndex(options);
        Put(store, new Order { Id = "orders/1", City = "Haifa", Street = "Herzl" });
        Put(store, new Order { Id = "orders/2", City = "Haifa", Street = "Allenby" });
        Assert.Equal(["orders/2", "orders/1"], Query(store, query, "Haifa"));

        Put(store, new Order { Id = "orders/3", City = "Haifa", Street = null });
        Assert.Equal(["orders/2", "orders/1", "orders/3"], Query(store, query, "Haifa"));
    }

    private IDocumentStore StoreWithIndex(Options options)
    {
        var store = GetDocumentStore(options);
        new Orders_Search().Execute(store);
        return store;
    }

    private static void Put(IDocumentStore store, Order order)
    {
        using var session = store.OpenSession();
        session.Store(order);
        session.SaveChanges();
    }

    private IEnumerable<string> Query(IDocumentStore store, string query, string city)
    {
        Indexes.WaitForIndexing(store);

        using var session = store.OpenSession();
        return session.Advanced.RawQuery<Order>($"from index 'Orders/Search' {query}")
            .AddParameter("city", city)
            .ToList()
            .Select(order => order.Id);
    }

    private class Order
    {
        public string Id { get; set; }
        public string City { get; set; }
        public string Street { get; set; }
    }

    private class Orders_Search : AbstractIndexCreationTask<Order>
    {
        public Orders_Search()
        {
            Map = orders => from order in orders select new { order.City, order.Street };
            CompoundField(x => x.City, x => x.Street);
        }
    }
}
