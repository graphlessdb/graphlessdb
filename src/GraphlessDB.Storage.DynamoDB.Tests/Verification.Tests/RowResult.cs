using System.Collections.Generic;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.Verification.Tests
{
    internal sealed record RowResult(
        string? Error,
        Dictionary<string, AttributeValue>? Stored,
        Dictionary<string, AttributeValue> Old,
        Dictionary<string, AttributeValue> New);
}
