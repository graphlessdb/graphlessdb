using System;
using System.Collections.Generic;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.Verification.Tests
{
    internal sealed record RowWrite(
        string Table,
        Dictionary<string, AttributeValue> Key,
        Func<Dictionary<string, AttributeValue>, bool> Condition,
        Func<Dictionary<string, AttributeValue>, Dictionary<string, AttributeValue>?>? Update,
        bool ReturnsFailedRow = false);
}
