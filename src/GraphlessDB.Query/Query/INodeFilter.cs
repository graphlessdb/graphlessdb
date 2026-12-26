using System.Diagnostics.CodeAnalysis;

namespace GraphlessDB.Query
{
    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicProperties)]
    public interface INodeFilter
    {
        DateTimeFilter? CreatedAt { get; set; }
    }
}
