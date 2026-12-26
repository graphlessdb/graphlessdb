using GraphlessDB.Collections;
using GraphlessDB.Query.Services;

namespace GraphlessDB.Query
{
    public interface IFluentQuery
    {
        IGraphQueryExecutionService GraphQueryService { get; }

        ImmutableTree<string, GraphQueryNode> Query { get; }

        string Key { get; }
    }
}
