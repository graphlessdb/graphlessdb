using GraphlessDB.Collections;
using GraphlessDB.Query;

namespace GraphlessDB
{
    public static class GraphDBQueryExtensions
    {
        public static FluentGraphQuery<DefaultGraph> Graph(this IGraphDB source)
        {
            return new FluentGraphQuery<DefaultGraph>(source.QueryExecutionService, ImmutableTree<string, Query.GraphQueryNode>.Empty, string.Empty);
        }

        public static FluentGraphQuery<TGraph> Graph<TGraph>(this IGraphDB source) where TGraph : IGraph
        {
            return new FluentGraphQuery<TGraph>(source.QueryExecutionService, ImmutableTree<string, Query.GraphQueryNode>.Empty, string.Empty);
        }
    }
}
