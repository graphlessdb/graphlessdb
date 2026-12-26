using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public sealed record NodePushdownQueryData(
        OrderArguments Order,
        NodeFilterArguments? Filter);
}
