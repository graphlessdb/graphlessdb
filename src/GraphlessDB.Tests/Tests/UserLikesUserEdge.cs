using System;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Tests
{
    public sealed record UserLikesUserEdge(DateTime CreatedAt, DateTime UpdatedAt, DateTime DeletedAt, string InId, string OutId, string LikedByUsername, string LikesUsername)
    : IEdge(CreatedAt, UpdatedAt, DeletedAt, InId, OutId)
    {
        public static UserLikesUserEdge New(User inNode, User outNode)
        {
            var now = DateTime.UtcNow;
            return new UserLikesUserEdge(now, now, DateTime.MinValue, inNode.Id, outNode.Id, inNode.Username, outNode.Username);
        }
    }
}
