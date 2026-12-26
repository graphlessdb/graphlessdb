using System;
using System.Linq;

namespace GraphlessDB.Storage
{
    public static class WriteRDFTriplesRequestExtensions
    {
        public static void CheckItemsAreDistinct(this WriteRDFTriplesRequest source)
        {
            if (source.Items.Select(GetTableNameAndKey).Distinct().Count() < source.Items.Count)
            {
                throw new GraphlessDBOperationException("A request cannot include more than one operation on an item");
            }
        }

        public static (string TableName, RDFTripleKey Key) GetTableNameAndKey(this WriteRDFTriple source)
        {
            return source switch
            {
                { Add: { } add } => (add.TableName, add.Item.AsKey()),
                { Update: { } update } => (update.TableName, update.Item.AsKey()),
                { Delete: { } delete } => (delete.TableName, delete.Key),
                { UpdateAllEdgesVersion: { } update } => (update.TableName, update.Key),
                { IncrementAllEdgesVersion: { } increment } => (increment.TableName, increment.Key),
                { CheckRDFTripleVersion: { } check } => (check.TableName, check.Key),
                _ => throw new NotSupportedException("The request has no operation"),
            };
        }
    }
}
