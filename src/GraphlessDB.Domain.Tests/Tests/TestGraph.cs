

using GraphlessDB.Query;


namespace GraphlessDB.Tests
{
    [GraphlessDBSchema("""
    node Car {
        CreatedAt: DateTime
    }
    node User {
        CreatedAt: DateTime
        Username: String
    }
    edge UserLikesUser {
        in LikedByUsers: User
        out LikesUsers: User
        CreatedAt: DateTime
        LikedByUsername: String
        LikesUsername: String
    }
    edge UserOwnsCar {
        in OwnedByUser: User
        out OwnsCars: Car
        CreatedAt: DateTime
    }
    """)]
    public sealed class TestGraph : IGraph;
}
