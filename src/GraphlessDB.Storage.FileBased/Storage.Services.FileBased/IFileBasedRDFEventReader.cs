using System.Collections.Immutable;

namespace GraphlessDB.Storage.Services.FileBased
{
    internal interface IFileBasedRDFEventReader
    {
        OneAtATime Turns { get; }

        void OnRDFTripleAdded(RDFTriple rdfTriple);

        void OnRDFTripleUpdated(RDFTriple rdfTriple);

        ImmutableList<RDFTriple> DequeueRDFTripleEvents();

        void ReturnRDFTripleEvents(ImmutableList<RDFTriple> values);
    }
}
