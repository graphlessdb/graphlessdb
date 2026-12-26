using System;
using GraphlessDB.DynamoDB.Transactions.Storage;

namespace GraphlessDB.DynamoDB.Transactions
{
    public sealed record HouseKeepTransactionResponse(
        Transaction Transaction,
        HouseKeepTransactionAction Action,
        Exception? Error);
}
