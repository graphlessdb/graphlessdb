namespace GraphlessDB.Domain.Graph
{
    public sealed record EdgeByPropCheck(
        string EdgeTypeName,
        string InId,
        string EdgePropName,
        string EdgePropValue,
        bool Exists);
}
