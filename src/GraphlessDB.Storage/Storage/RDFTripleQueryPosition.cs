namespace GraphlessDB.Storage
{
    public sealed record RDFTripleQueryPosition(int Index, PartitionPosition Position, RDFTriple? RDFTriple);
}
