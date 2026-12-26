using System.Collections.Immutable;

namespace GraphlessDB.DynamoDB.Transactions
{
    public sealed record RunHouseKeepingResponse(ImmutableList<HouseKeepTransactionResponse> Items);
}
