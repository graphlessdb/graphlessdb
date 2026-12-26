namespace GraphlessDB.Domain.Graph
{
    public sealed record ToEdgeQueryRequest(
        string NodeTypeName,
        string? EdgeTypeName,
        Connection<RelayEdge<INode>, INode> NodeConnection,
        OrderArguments? OrderBy,
        EdgeFilterArguments? FilterBy,
        ConnectionArguments? ConnectionArguments,
        bool ConsistentRead);
}
