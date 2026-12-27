using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed class TestNodeOrderWithEnumProperty : INodeOrder
    {
        public OrderDirection? CreatedAt { get; set; }
        public OrderDirection? EnumProperty { get; set; }
    }
}
