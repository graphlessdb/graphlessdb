/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System.Collections.Immutable;

namespace GraphlessDB.Storage.Services.FileBased
{
    internal interface IFileBasedRDFEventReader
    {
        /// <summary>
        /// Gives each call that processes events its turn.
        /// </summary>
        OneAtATime Turns { get; }

        void OnRDFTripleAdded(RDFTriple rdfTriple);

        void OnRDFTripleUpdated(RDFTriple rdfTriple);

        ImmutableList<RDFTriple> DequeueRDFTripleEvents();

        /// <summary>
        /// Puts back events that were not processed, before any that have been added since.
        /// </summary>
        void ReturnRDFTripleEvents(ImmutableList<RDFTriple> values);
    }
}
