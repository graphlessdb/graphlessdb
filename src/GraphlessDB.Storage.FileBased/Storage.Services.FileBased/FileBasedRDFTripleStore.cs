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

        private GraphlessDBOperationException Damaged(int index, Exception? innerException)
        {
            return new GraphlessDBOperationException($"Line {index + 1} of {_filePath} cannot be read. Correct or remove it to continue.", innerException);
        }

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
            }
        }
    }
}
