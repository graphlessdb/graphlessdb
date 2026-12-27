using System.Collections.Immutable;
using GraphlessDB.Collections;

namespace GraphlessDB.Query
{
    public sealed record GraphExecutionContext(
        IGraphQueryExecutionService GraphQueryService,
        ImmutableTree<string, GraphQueryNode> Query,
        ImmutableDictionary<string, GraphResult> ResultItems);
}
