namespace GraphlessDB.Domain.Graph
{
    public sealed record GetConnectionResponse(Connection<RelayEdge<INode>, INode> Connection);
}
