namespace GraphlessDB.Domain.Graph
{
    public sealed record ToEdgeQueryResponse(Connection<RelayEdge<EdgeKey>, EdgeKey> Connection);
}
