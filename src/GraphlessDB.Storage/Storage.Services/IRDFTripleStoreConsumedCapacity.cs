namespace GraphlessDB.Storage.Services
{
    public interface IRDFTripleStoreConsumedCapacity
    {
        void AddConsumedCapacity(RDFTripleStoreConsumedCapacity value);

        RDFTripleStoreConsumedCapacity GetConsumedCapacity();

        void ResetConsumedCapacity();
    }
}
