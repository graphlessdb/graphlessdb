namespace GraphlessDB.Query.Services.Tests
{
    internal sealed class TestNodeFilterWithNullableIdProperty : INodeFilter
    {
        public DateTimeFilter? CreatedAt { get; set; }
        public IdFilter? NullableId { get; set; }
    }
}
