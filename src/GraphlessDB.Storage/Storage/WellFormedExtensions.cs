using System.Linq;
using GraphlessDB.Text;

namespace GraphlessDB.Storage
{
    internal static class WellFormedExtensions
    {
        public static GetRDFTriplesRequest ToWellFormed(this GetRDFTriplesRequest source)
        {
            return source with { Keys = [.. source.Keys.Select(ToWellFormed)] };
        }

        public static ScanRDFTriplesRequest ToWellFormed(this ScanRDFTriplesRequest source)
        {
            return source with { ExclusiveStartKey = source.ExclusiveStartKey?.ToWellFormed() };
        }

        public static QueryRDFTriplesRequest ToWellFormed(this QueryRDFTriplesRequest source)
        {
            return source with
            {
                Subject = Utf8Text.ToWellFormed(source.Subject),
                PredicateBeginsWith = Utf8Text.ToWellFormed(source.PredicateBeginsWith),
                ExclusiveStartKey = source.ExclusiveStartKey?.ToWellFormed(),
            };
        }

        public static QueryRDFTriplesByPartitionAndPredicateRequest ToWellFormed(this QueryRDFTriplesByPartitionAndPredicateRequest source)
        {
            return source with
            {
                Partition = Utf8Text.ToWellFormed(source.Partition),
                PredicateBeginsWith = Utf8Text.ToWellFormed(source.PredicateBeginsWith),
                ExclusiveStartKey = source.ExclusiveStartKey == null
                    ? null
                    : new RDFTripleKeyWithPartition(
                        Utf8Text.ToWellFormed(source.ExclusiveStartKey.Subject),
                        Utf8Text.ToWellFormed(source.ExclusiveStartKey.Predicate),
                        Utf8Text.ToWellFormed(source.ExclusiveStartKey.Partition)),
            };
        }

        public static WriteRDFTriplesRequest ToWellFormed(this WriteRDFTriplesRequest source)
        {
            return source with { Items = [.. source.Items.Select(ToWellFormed)] };
        }

        private static WriteRDFTriple ToWellFormed(WriteRDFTriple source)
        {
            return source switch
            {
                { Add: { } add } => WriteRDFTriple.Create(add with { Item = ToWellFormed(add.Item) }),
                { Update: { } update } => WriteRDFTriple.Create(update with { Item = ToWellFormed(update.Item) }),
                { Delete: { } delete } => WriteRDFTriple.Create(delete with { Key = delete.Key.ToWellFormed() }),
                { UpdateAllEdgesVersion: { } update } => WriteRDFTriple.Create(update with { Key = update.Key.ToWellFormed() }),
                { IncrementAllEdgesVersion: { } increment } => WriteRDFTriple.Create(increment with { Key = increment.Key.ToWellFormed() }),
                { CheckRDFTripleVersion: { } check } => WriteRDFTriple.Create(check with { Key = check.Key.ToWellFormed() }),
                _ => source,
            };
        }

        private static RDFTripleKey ToWellFormed(this RDFTripleKey source)
        {
            return new RDFTripleKey(Utf8Text.ToWellFormed(source.Subject), Utf8Text.ToWellFormed(source.Predicate));
        }

        private static RDFTriple ToWellFormed(RDFTriple source)
        {
            return source with
            {
                Subject = Utf8Text.ToWellFormed(source.Subject),
                Predicate = Utf8Text.ToWellFormed(source.Predicate),
                IndexedObject = Utf8Text.ToWellFormed(source.IndexedObject),
                Object = Utf8Text.ToWellFormed(source.Object),
                Partition = Utf8Text.ToWellFormed(source.Partition),
            };
        }
    }
}
