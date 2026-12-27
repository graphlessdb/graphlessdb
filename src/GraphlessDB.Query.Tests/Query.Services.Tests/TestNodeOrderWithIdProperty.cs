using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query.Services.Tests
{
    internal sealed class TestNodeOrderWithIdProperty : INodeOrder
    {
        public OrderDirection? CreatedAt { get; set; }
        public OrderDirection? Id { get; set; }
    }
}
