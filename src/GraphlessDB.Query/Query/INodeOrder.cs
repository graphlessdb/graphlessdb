using System.Diagnostics.CodeAnalysis;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)]
    public interface INodeOrder
    {
        OrderDirection? CreatedAt { get; set; }
    }
}
