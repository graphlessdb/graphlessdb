

using GraphlessDB.Domain.Graph;


namespace GraphlessDB.Query
{
    public record NodeByNodeQuery(INode Node, bool ConsistentRead, string? Tag) : GraphQuery;
}
