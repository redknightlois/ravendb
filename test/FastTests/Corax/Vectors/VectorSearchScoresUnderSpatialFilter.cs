using System.Linq;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Server.Config;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Corax.Vectors;

public class VectorSearchScoresUnderSpatialFilter(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenTheory(RavenTestCategory.Vector | RavenTestCategory.Corax | RavenTestCategory.Querying)]
    [InlineData("spatial.within(Location, spatial.circle(60, 30, 30, 'miles'))")]
    [InlineData("not spatial.within(Location, spatial.circle(60, 0, 0, 'miles'))")]
    public void VectorSearchOrderedByScoreReturnsSimilarityOrderAndScores(string spatialFilter)
    {
        var options = Options.ForSearchEngine(RavenSearchEngineMode.Corax);
        options.ModifyDatabaseRecord += record => record.Settings[RavenConfiguration.GetKey(x => x.Indexing.CoraxIncludeDocumentScore)] = "true";
        using var store = GetDocumentStore(options);

        using (var session = store.OpenSession())
        {
            session.Store(new Place(30, 30, [0.8f, 0.6f]), "places/1");
            session.Store(new Place(30, 30, [0.6f, 0.8f]), "places/2");
            session.Store(new Place(0, 0, [1f, 0f]), "places/3");
            session.Store(new Place(30, 30, [0.96f, 0.28f]), "places/4");
            session.SaveChanges();
        }

        new Places().Execute(store);
        Indexes.WaitForIndexing(store);

        using (var session = store.OpenSession())
        {
            var results = session.Advanced
                .RawQuery<Place>($"from index 'Places' where vector.search(Embedding, $vec, 0.5) and {spatialFilter} order by score()")
                .AddParameter("vec", new[] { 1f, 0f })
                .WaitForNonStaleResults()
                .ToList();

            Assert.Equal(new[] { "places/4", "places/1", "places/2" }, results.Select(session.Advanced.GetDocumentId));

            var scores = results.Select(x => session.Advanced.GetMetadataFor(x).GetDouble(Constants.Documents.Metadata.IndexScore)).ToArray();
            Assert.Equal(0.96, scores[0], 0.001);
            Assert.Equal(0.8, scores[1], 0.001);
            Assert.Equal(0.6, scores[2], 0.001);
        }
    }

    private record Place(double Lat, double Lon, float[] Embedding);

    private class Places : AbstractIndexCreationTask<Place>
    {
        public Places()
        {
            Map = places => from p in places
                select new { Location = CreateSpatialField(p.Lat, p.Lon), Embedding = CreateVector(p.Embedding) };
        }
    }
}
