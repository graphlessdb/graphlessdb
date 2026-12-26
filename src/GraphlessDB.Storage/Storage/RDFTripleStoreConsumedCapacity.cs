namespace GraphlessDB.Storage
{
    public sealed record RDFTripleStoreConsumedCapacity(double CapacityUnits, double ReadCapacityUnits, double WriteCapacityUnits)
    {
        public static RDFTripleStoreConsumedCapacity None()
        {
            return new RDFTripleStoreConsumedCapacity(0d, 0d, 0d);
        }
    }
}
