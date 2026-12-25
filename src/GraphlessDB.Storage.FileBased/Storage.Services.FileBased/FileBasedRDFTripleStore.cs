/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Storage.Services.InMemory;
using Microsoft.Extensions.Options;

namespace GraphlessDB.Storage.Services.FileBased
{
    /// <summary>
    /// The in-memory store, read from a file for each request and written back to it. Only one store may use a directory
    /// at a time.
    /// </summary>
    internal sealed class FileBasedRDFTripleStore : IRDFTripleStore<StoreType.Data>
    {
        private readonly string _tableName;
        private readonly string _filePath;
        private readonly Threading.Lock _locker = new();
        private readonly IFileBasedRDFEventReader _rdfEventHandler;

        public FileBasedRDFTripleStore(
            IOptions<GraphOptions> graphOptions,
            IOptions<FileBasedRDFTripleStoreOptions> storageOptions,
            IFileBasedRDFEventReader rdfEventHandler)
        {
            _tableName = graphOptions.Value.TableName;
            _rdfEventHandler = rdfEventHandler ?? throw new ArgumentNullException(nameof(rdfEventHandler));

            var directory = Path.Combine(storageOptions.Value.StoragePath, "data");
            Directory.CreateDirectory(directory);
            _filePath = Path.Combine(directory, "partition-0.jsonl");
            if (!File.Exists(_filePath))
            {
                File.WriteAllText(_filePath, string.Empty);
            }
        }

        public Task<GetRDFTriplesResponse> GetRDFTriplesAsync(
            GetRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return Task.FromResult(Load().Get(request));
        }

        public Task<ScanRDFTriplesResponse> ScanRDFTriplesAsync(
            ScanRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return Task.FromResult(Load().Scan(request, cancellationToken));
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesAsync(
            QueryRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return Task.FromResult(Load().Query(request, cancellationToken));
        }

        public Task<QueryRDFTriplesResponse> QueryRDFTriplesByPartitionAndPredicateAsync(
            QueryRDFTriplesByPartitionAndPredicateRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            return Task.FromResult(Load().Query(request, cancellationToken));
        }

        public Task<WriteRDFTriplesResponse> WriteRDFTriplesAsync(
            WriteRDFTriplesRequest request, CancellationToken cancellationToken)
        {
            request = request.ToWellFormed();
            lock (_locker)
            {
                Save(Load().Write(request));

                // Within the lock, so that events are in the order of the writes
                request.Items.ForEach(OnWriteRDFTripleEvent);
            }

            return Task.FromResult(new WriteRDFTriplesResponse(RDFTripleStoreConsumedCapacity.None()));
        }

        public Task RunHouseKeepingAsync(CancellationToken cancellationToken)
        {
            return Task.CompletedTask;
        }

        [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "RDFTriple is preserved")]
        private InMemoryRDFTripleStoreTable Load()
        {
            string[] lines;
            lock (_locker)
            {
                lines = File.ReadAllLines(_filePath);
            }

            var items = new List<RDFTriple>(lines.Length);
            for (var i = 0; i < lines.Length; i++)
            {
                if (string.IsNullOrWhiteSpace(lines[i]))
                {
                    continue;
                }

                try
                {
                    var item = JsonSerializer.Deserialize<RDFTriple>(lines[i]);
                    if (item is { Subject: not null, Predicate: not null, Partition: not null })
                    {
                        items.Add(item);
                        continue;
                    }
                }
                catch (JsonException ex)
                {
                    throw Damaged(i, ex);
                }

                throw Damaged(i, null);
            }

            return InMemoryRDFTripleStoreTable.Create(_tableName, items);
        }

        // Leaving out the line would delete the item for good on the next write
        private GraphlessDBOperationException Damaged(int index, Exception? innerException)
        {
            return new GraphlessDBOperationException($"Line {index + 1} of {_filePath} cannot be read. Correct or remove it to continue.", innerException);
        }

        // The file is replaced in one step, so that it has all of a write or none of it, even after a crash
        [UnconditionalSuppressMessage("Trimming", "IL2026", Justification = "RDFTriple is preserved")]
        private void Save(InMemoryRDFTripleStoreTable table)
        {
            var newFilePath = _filePath + ".new";
            using (var stream = new FileStream(newFilePath, FileMode.Create, FileAccess.Write))
            {
                using (var writer = new StreamWriter(stream, leaveOpen: true))
                {
                    foreach (var item in table.Items)
                    {
                        writer.WriteLine(JsonSerializer.Serialize(item));
                    }
                }

                stream.Flush(flushToDisk: true);
            }

            File.Move(newFilePath, _filePath, overwrite: true);
        }

        private void OnWriteRDFTripleEvent(WriteRDFTriple value)
        {
            if (value.Add != null)
            {
                _rdfEventHandler.OnRDFTripleAdded(value.Add.Item);
                return;
            }

            if (value.Update != null)
            {
                _rdfEventHandler.OnRDFTripleUpdated(value.Update.Item);
                return;
            }
        }
    }
}
