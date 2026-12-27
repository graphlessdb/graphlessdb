namespace GraphlessDB.Query.Services.Tests
{
    internal sealed class TestNodeFilterWithNullableDateTimeProperty : INodeFilter
    {
        public DateTimeFilter? CreatedAt { get; set; }
        public DateTimeFilter? NullableDateTime { get; set; }
    }
}
