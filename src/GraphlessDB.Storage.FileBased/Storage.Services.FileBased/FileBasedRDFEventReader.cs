/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Immutable;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Threading;
using Microsoft.Extensions.Options;

namespace GraphlessDB.Storage.Services.FileBased
{
    internal sealed class FileBasedRDFEventReader(IOptions<GraphOptions> options) : IFileBasedRDFEventReader, IDisposable
    {
        private ImmutableList<RDFTriple> _events = [];
        private readonly Lock _locker = new();

        public OneAtATime Turns { get; } = new();

        public void Dispose()
        {
            Turns.Dispose();
        }

        public void OnRDFTripleAdded(RDFTriple rdfTriple)
        {
            if (rdfTriple.Predicate.StartsWith(HasType.ByGraphName(options.Value.GraphName), StringComparison.Ordinal))
            {
                lock (_locker)
                {
                    _events = _events.Add(rdfTriple);
                }
            }
        }

        public void OnRDFTripleUpdated(RDFTriple rdfTriple)
        {
            if (rdfTriple.Predicate.StartsWith(HasType.ByGraphName(options.Value.GraphName), StringComparison.Ordinal))
            {
                lock (_locker)
                {
                    _events = _events.Add(rdfTriple);
                }
            }
        }

        public ImmutableList<RDFTriple> DequeueRDFTripleEvents()
        {
            lock (_locker)
            {
                var events = _events;
                _events = [];
                return events;
            }
        }

        public void ReturnRDFTripleEvents(ImmutableList<RDFTriple> values)
        {
            lock (_locker)
            {
                _events = values.AddRange(_events);
            }
        }
    }
}
