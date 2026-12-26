using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;

namespace GraphlessDB.Query
{
    public record ZipNodeConnectionQuery(
        ImmutableTree<string, GraphQueryNode> Other,
        ConnectionArguments Page,
        int PreFilteredPageSize,
        string? Tag) : GraphQuery;
}
