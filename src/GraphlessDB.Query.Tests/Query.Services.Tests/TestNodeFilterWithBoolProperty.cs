namespace GraphlessDB.Query.Services.Tests
{
    internal sealed class TestNodeFilterWithBoolProperty : INodeFilter
    {
        public IdFilter? Id { get; set; }
        public DateTimeFilter? CreatedAt { get; set; }
        public UnsupportedValueFilter? BoolProp { get; set; }
    }
}
