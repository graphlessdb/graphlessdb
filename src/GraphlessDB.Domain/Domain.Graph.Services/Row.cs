using GraphlessDB.Storage;

namespace GraphlessDB.Domain.Graph.Services
{
    internal sealed record Row(string Key, RDFTriple Item);
}
