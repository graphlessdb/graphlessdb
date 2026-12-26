using System.Collections.Immutable;

namespace GraphlessDB.Storage.Services.InMemory
{
    internal interface IInMemoryRDFEventReader
    {
        OneAtATime Turns { get; }

        void OnRDFTripleAdded(RDFTriple value);

        void OnRDFTripleUpdated(RDFTriple value);

        ImmutableList<RDFTriple> DequeueRDFTripleEvents();

        void ReturnRDFTripleEvents(ImmutableList<RDFTriple> values);
    }
}
