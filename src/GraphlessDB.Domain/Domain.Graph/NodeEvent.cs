namespace GraphlessDB.Domain.Graph
{
    public record NodeEvent(INode? New, INode? Old);
}
