using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public sealed record EdgePushdownQueryData(
        OrderArguments? Order,
        EdgeFilterArguments? Filter);
}
