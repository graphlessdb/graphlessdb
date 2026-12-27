using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.DynamoDB;
using GraphlessDB.DynamoDB.Transactions;
using GraphlessDB.DynamoDB.Transactions.Internal;
using GraphlessDB.DynamoDB.Transactions.Storage;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Verification.Tests
{
    [TestClass]
    public sealed class TransactionPartsTests
    {
        private const string Conflict = "TransactionConflict";
        private const string Failed = "ConditionalCheckFailed";

        private static readonly TransactionId s_id = new("tx");

        private static AttributeValue S(string value)
        {
            return new() { S = value };
        }

        private static Dictionary<string, AttributeValue> Row(string id, string state = "P", string finalized = "0", string version = "1", long ticks = 7)
        {
            return new()
            {
                [TransactionAttributeName.TXID.Value] = S(id),
                [TransactionAttributeName.STATE.Value] = S(state),
                [TransactionAttributeName.FINALIZED.Value] = S(finalized),
                [TransactionAttributeName.VERSION.Value] = new() { N = version },
                [TransactionAttributeName.DATE.Value] = new() { N = ticks.ToString(CultureInfo.InvariantCulture) },
            };
        }

        private static DefaultTransactionStore Transactions(Func<object, object> answer)
        {
            var client = Fake.Of<IAmazonDynamoDB>((_, args) => args[0] switch
            {
                ScanRequest r => Answer<ScanResponse>(r),
                GetItemRequest r => Answer<GetItemResponse>(r),
                PutItemRequest r => Answer<PutItemResponse>(r),
                UpdateItemRequest r => Answer<UpdateItemResponse>(r),
                _ => throw new NotSupportedException(),
            });
            Task<T> Answer<T>(object request)
            {
                return answer(request) is Exception ex ? Task.FromException<T>(ex) : Task.FromResult((T)answer(request));
            }

            var serializer = Fake.Of<IRequestRecordSerializer>((name, args) => name == "Serialize" ? new byte[] { 1 } : throw new NotSupportedException());
            return new DefaultTransactionStore(Fake.Options(new TransactionStoreOptions { TransactionTableName = "transactions" }), client, serializer);
        }

        private static TransactionCanceledException Cancelled(params string[] codes)
        {
            return new("Cancelled") { CancellationReasons = codes.Length == 0 ? null : [.. codes.Select(c => new CancellationReason { Code = c })] };
        }

        [TestMethod]
        [DataRow(1, "a", 1)]
        [DataRow(2, "a b", 2)]
        [DataRow(3, "a b c", 2)]
        [DataRow(4, "a b c d", 4)]
        [DataRow(9, "a b c d", 4)]
        public async Task TransactionsAreListedFromAsManyPagesAsAreNeeded(int limit, string expected, int expectedPages)
        {
            var pages = new[] { "a x", "b c", "", "d" };
            var keys = new Dictionary<string, AttributeValue>?[] { new() { ["k"] = S("1") }, new() { ["k"] = S("2") }, new() { ["k"] = S("3") }, limit == 4 ? [] : null };
            var requests = new List<string>();
            var store = Transactions(request =>
            {
                var scan = (ScanRequest)request;
                Assert.AreEqual(("transactions", true, limit), (scan.TableName, scan.ConsistentRead, scan.Limit));
                var page = int.Parse(scan.ExclusiveStartKey?.GetValueOrDefault("k")?.S ?? "0", CultureInfo.InvariantCulture);
                requests.Add($"{page}");
                return new ScanResponse
                {
                    Items = [.. pages[page].Split(' ', StringSplitOptions.RemoveEmptyEntries).Select(id => Row(id))],
                    LastEvaluatedKey = keys[page],
                };
            });
            var found = await store.ListAsync(limit, t => t.Id != "x", default);
            Assert.AreEqual(expected, string.Join(" ", found.Select(t => t.Id)));
            Assert.AreEqual(string.Join(" ", Enumerable.Range(0, expectedPages)), string.Join(" ", requests.Distinct()));
        }

        [TestMethod]
        [DataRow("C", "0", "Add")]
        [DataRow("C", "1", "Update")]
        [DataRow("R", "0", "Append")]
        public async Task WhatWasReadBeforeIsNotWhyAWriteIsRefused(string state, string finalized, string write)
        {
            var isRefused = false;
            var store = Transactions(request =>
            {
                if (request is GetItemRequest get)
                {
                    Assert.IsTrue(get.ConsistentRead);
                    return new GetItemResponse { Item = isRefused ? Row("tx", state, finalized) : Row("tx"), IsItemSet = true };
                }

                isRefused = true;
                return new ConditionalCheckFailedException(Failed);
            });
            var transaction = await store.GetAsync(s_id, false, default);
            Assert.AreEqual(TransactionState.Active, transaction.State);
            Func<Task> action = write switch
            {
                "Add" => () => store.AddAsync(transaction, default),
                "Update" => () => store.UpdateAsync(transaction, default),
                _ => () => store.AppendRequestAsync(transaction, new GetItemRequest(), default),
            };
            var error = state == "C"
                ? (Exception)await Assert.ThrowsExceptionAsync<TransactionCommittedException>(action)
                : await Assert.ThrowsExceptionAsync<TransactionRolledBackException>(action);
            Assert.IsInstanceOfType<ConditionalCheckFailedException>(error.InnerException);
        }

        [TestMethod]
        public async Task RequestsAreInTheOrderThatTheyWereMade()
        {
            var row = Row("tx");
            row[TransactionAttributeName.REQUESTS.Value] = new() { BS = [new([2]), new([3]), new([1])] };
            var store = new DefaultTransactionStore(
                Fake.Options(new TransactionStoreOptions { TransactionTableName = "transactions" }),
                Fake.Of<IAmazonDynamoDB>((_, _) => Task.FromResult(new GetItemResponse { Item = row, IsItemSet = true })),
                Fake.Of<IRequestRecordSerializer>((_, args) => RequestRecord.Create(((byte[])args[0]!)[0], new GetItemRequest())));
            Assert.AreEqual("1 2 3", string.Join(" ", (await store.GetAsync(s_id, true, default)).Requests.Select(r => r.Id)));
        }

        [TestMethod]
        public async Task OnlyItemsThatTheTransactionHasLockedAreBackedUp()
        {
            var details = "abc".Select(k => new ItemRequestDetail(Key($"{k}"), RequestAction.Put, null, [], [])).ToImmutableList();
            var versioned = new VersionedItemStore(
                Fake.Options(new AmazonDynamoDBOptions()),
                Fake.Of<IRequestService>((_, _) => Task.FromResult(details)),
                new TransactionServiceEvents(),
                Fake.Of<ITransactionStore>((_, _) => null),
                Fake.Of<IAmazonDynamoDB>((_, _) => Task.FromResult(new TransactGetItemsResponse
                {
                    Responses = [new() { Item = Locked("a", "x", "tx", false) }, new() { Item = Locked("b", "x", "other", false) }, new() { Item = Locked("c", "x", "tx", true) }],
                })));
            var items = await versioned.GetItemsToBackupAsync(s_id, new TransactWriteItemsRequest(), default);
            Assert.AreEqual(Key("a"), items.Single().Key);
        }

        [TestMethod]
        public async Task WhetherATransactionExistsIsReadConsistently()
        {
            var requests = new List<string>();
            var isThere = false;
            var store = Transactions(request =>
            {
                var get = (GetItemRequest)request;
                requests.Add($"{get.TableName} {get.Key.Single().Key}={get.Key.Single().Value.S} {string.Join(",", get.AttributesToGet)} {get.ConsistentRead}");
                return new GetItemResponse { Item = isThere ? Row("tx") : [], IsItemSet = isThere };
            });
            Assert.IsFalse(await store.ContainsAsync(s_id, default));
            isThere = true;
            Assert.IsTrue(await store.ContainsAsync(s_id, default));
            Assert.AreEqual("transactions _TxId=tx _TxId True", requests.Distinct().Single());
        }

        [TestMethod]
        public async Task TheLatestTransactionIsRemembered()
        {
            var reads = 0;
            var written = new List<Dictionary<string, AttributeValue>>();
            var store = Transactions(request =>
            {
                switch (request)
                {
                    case GetItemRequest:
                        reads++;
                        return new GetItemResponse { Item = Row("tx"), IsItemSet = true };
                    case PutItemRequest put:
                        written.Add(put.Item);
                        return new PutItemResponse();
                    default:
                        written.Add(((UpdateItemRequest)request).ExpressionAttributeValues);
                        return new UpdateItemResponse();
                }
            });
            var transaction = await store.GetAsync(s_id, false, default);
            var isReadTwice = reads;
            Assert.AreEqual(transaction, await store.GetAsync(s_id, false, default));
            Assert.AreEqual(isReadTwice, reads);

            var appended = await store.AppendRequestAsync(transaction, new GetItemRequest(), default);
            Assert.AreEqual(2, appended.Version);
            Assert.AreSame(appended, await store.GetAsync(s_id, false, default));

            var before = TestClock.Now;
            var updated = await store.UpdateAsync(appended with { State = TransactionState.Committed, Version = 3 }, default);
            Assert.IsTrue(updated.LastUpdateDateTime >= before);
            Assert.AreSame(updated, await store.GetAsync(s_id, false, default));
            Assert.AreEqual(isReadTwice, reads);
            Assert.AreEqual("1", written[^1][$":{TransactionAttributeName.FINALIZED.Value}"].S);
            Assert.AreEqual(updated.LastUpdateDateTime.Ticks, long.Parse(written[^1][$":{TransactionAttributeName.DATE.Value}"].N, CultureInfo.InvariantCulture));

            await store.AddAsync(new Transaction("new", TransactionState.Active, 1, before, []), default);
            Assert.AreEqual("0", written[^1][TransactionAttributeName.FINALIZED.Value].S);
        }

        [TestMethod]
        public async Task DamagedTransactionsAreErrors()
        {
            async Task<Transaction> ReadAsync(Action<Dictionary<string, AttributeValue>> damage)
            {
                var row = Row("tx");
                damage(row);
                return await Transactions(_ => new GetItemResponse { Item = row, IsItemSet = true }).GetAsync(s_id, true, default);
            }

            var (state, date, requests) = (TransactionAttributeName.STATE.Value, TransactionAttributeName.DATE.Value, TransactionAttributeName.REQUESTS.Value);
            foreach (var (damage, message) in new (Action<Dictionary<string, AttributeValue>>, string)[]
            {
                (r => r.Remove(state), "Unrecognized transaction state: "),
                (r => r[state] = null!, "Unrecognized transaction state: "),
                (r => r[state] = S("X"), "Unrecognized transaction state: X"),
                (r => r.Remove(date), "Expected date attribute to be defined"),
                (r => r[date] = null!, "Expected date attribute to be defined"),
                (r => r[date] = S("1"), "Expected date attribute to be defined"),
                (r => r[date] = new() { N = "x" }, "Expected valid date attribute, was: x"),
            })
            {
                Assert.AreEqual(message, (await Assert.ThrowsExceptionAsync<InvalidOperationException>(() => ReadAsync(damage))).Message);
            }

            Assert.IsTrue((await ReadAsync(r => r.Remove(requests))).Requests.IsEmpty);
            Assert.IsTrue((await ReadAsync(r => r[requests] = null!)).Requests.IsEmpty);
        }

        [TestMethod]
        [DataRow(TransactionState.Active, 0, "", "error")]
        [DataRow(TransactionState.Committing, 0, "", "error")]
        [DataRow(TransactionState.RollingBack, 0, "", "error")]
        [DataRow(TransactionState.Committed, 60, "", "False")]
        [DataRow(TransactionState.RolledBack, 60, "", "False")]
        [DataRow(TransactionState.Committed, 5, "", "remove True")]
        [DataRow(TransactionState.RolledBack, 5, "", "remove True")]
        [DataRow(TransactionState.Committed, 30, "", "remove True")]
        [DataRow(TransactionState.Committed, 31, "", "False")]
        [DataRow(TransactionState.Committed, 5, "missing", "remove False")]
        [DataRow(TransactionState.Committed, 5, "refused", "remove error")]
        [DataRow(null, 5, "", "False")]
        public async Task OnlyFinishedTransactionsThatAreOldEnoughAreRemoved(object? state, int minutes, string removal, string expected)
        {
            var log = new List<string>();
            var clock = new TestClock();
            var updatedAt = clock.GetUtcNow().UtcDateTime;
            clock.Add(TimeSpan.FromMinutes(30));
            var store = Fake.Of<ITransactionStore>((name, args) =>
            {
                Assert.AreEqual(s_id, args[0]);
                if (name == "GetAsync")
                {
                    Assert.AreEqual(true, args[1]);
                    return state == null
                        ? Task.FromException<Transaction>(new TransactionNotFoundException(s_id.Id))
                        : Task.FromResult(new Transaction(s_id.Id, (TransactionState)state, 1, updatedAt, []));
                }

                log.Add("remove");
                return removal switch
                {
                    "missing" => Task.FromException(new TransactionNotFoundException(s_id.Id)),
                    "refused" => Task.FromException(new ConditionalCheckFailedException(Failed)),
                    _ => Task.CompletedTask,
                };
            });
            try
            {
                log.Add($"{await store.TryRemoveAsync(s_id, TimeSpan.FromMinutes(minutes), clock, default)}");
            }
            catch (TransactionException ex)
            {
                Assert.AreEqual(s_id.Id, ex.TxId);
                Assert.AreEqual(removal == "refused" ? "Transaction was completed but could not be deleted" : "You can only delete a transaction that is committed or rolledback", ex.Message);
                log.Add("error");
            }

            Assert.AreEqual(expected, string.Join(" ", log));
        }

        [TestMethod]
        [DataRow(-1, true)]
        [DataRow(1, false)]
        public async Task TheAgeOfATransactionIsMeasuredWithTheSystemClockByDefault(int hours, bool expected)
        {
            var updatedAt = TimeProvider.System.GetUtcNow().UtcDateTime;
            var store = Fake.Of<ITransactionStore>((name, _) => name == "GetAsync"
                ? Task.FromResult(new Transaction(s_id.Id, TransactionState.Committed, 1, updatedAt, []))
                : Task.CompletedTask);
            Assert.AreEqual(expected, await store.TryRemoveAsync(s_id, TimeSpan.FromHours(hours), default));
        }

        [TestMethod]
        public void ANewTransactionIsStampedWithTheTimeOfTheClock()
        {
            var clock = new TestClock();
            clock.Add(TimeSpan.FromDays(3));
            var transaction = Transaction.CreateNew(clock);
            Assert.AreEqual(clock.GetUtcNow().UtcDateTime, transaction.LastUpdateDateTime);
            Assert.AreEqual(TransactionState.Active, transaction.State);
            Assert.AreEqual(1, transaction.Version);
            Assert.AreEqual(0, transaction.Requests.Count);
            Assert.AreNotEqual(transaction.Id, Transaction.CreateNew(clock).Id);
            Assert.AreEqual(new TransactionId(transaction.Id), transaction.GetId());
            Assert.AreEqual(new TransactionVersion(transaction.Id, 1), transaction.GetVersion());

            var before = TimeProvider.System.GetUtcNow().UtcDateTime;
            var updatedAt = Transaction.CreateNew().LastUpdateDateTime;
            Assert.IsTrue(updatedAt >= before && updatedAt <= TimeProvider.System.GetUtcNow().UtcDateTime);
        }

        [TestMethod]
        public async Task TheImagesOfEveryRequestAreDeleted()
        {
            var deleted = new List<TransactionVersion>();
            var store = Fake.Of<IItemImageStore>((name, args) =>
            {
                if (name == "GetTransactionVersions")
                {
                    return Task.FromResult(ImmutableList.Create(new TransactionVersion("tx", 1), new TransactionVersion("tx", 4)));
                }

                deleted.Add((TransactionVersion)args[0]!);
                return Task.CompletedTask;
            });
            await store.DeleteItemImagesAsync(s_id, default);
            Assert.AreEqual("1 4", string.Join(" ", deleted.Select(v => v.Version)));

            deleted.Clear();
            var requests = Enumerable.Range(2, 2).Select(id => RequestRecord.Create(id, new GetItemRequest())).ToImmutableList();
            await store.DeleteItemImagesAsync(new Transaction("tx", TransactionState.Committed, 1, default, requests), default);
            Assert.AreEqual("tx 2, tx 3", string.Join(", ", deleted.Select(v => $"{v.Id} {v.Version}")));
        }

        [TestMethod]
        [Timeout(30000)]
        public async Task TheKeysOfATableAreAskedForOnce()
        {
            var (asked, held) = (new List<string>(), new TaskCompletionSource());
            using var service = new TableSchemaService(Fake.Of<IAmazonDynamoDB>((_, args) => DescribeAsync(((DescribeTableRequest)args[0]!).TableName)));
            async Task<DescribeTableResponse> DescribeAsync(string name)
            {
                asked.Add(name);
                if (name == "slow")
                {
                    await held.Task;
                }

                return new DescribeTableResponse { Table = new TableDescription { TableName = "other", KeySchema = [new KeySchemaElement(name, KeyType.HASH)] } };
            }

            Assert.AreEqual("a", (await service.GetTableSchemaAsync("a", default)).Single().AttributeName);
            var slow = new[] { service.GetTableSchemaAsync("slow", default), service.GetTableSchemaAsync("slow", default) };

            Assert.AreEqual("a", (await service.GetTableSchemaAsync("a", default)).Single().AttributeName);

            service.Dispose();
            held.SetResult();
            Assert.AreEqual("slow slow", string.Join(" ", (await Task.WhenAll(slow)).Select(s => s.Single().AttributeName)));
            Assert.AreEqual("a slow", string.Join(" ", asked));
        }

        [TestMethod]
        public async Task ItemsAreLockedInTheOrderOfTheirTableAndKey()
        {
            static ItemKey Key(string table, params (string Name, AttributeValue Value)[] values)
            {
                return ItemKey.Create(table, values.ToImmutableDictionary(v => v.Name, v => v.Value));
            }

            static AttributeValue B(params byte[] value)
            {
                return new() { B = new MemoryStream(value) };
            }

            ItemKey[] keys =
            [
                Key("t", ("a", new() { N = "1" })),
                Key("t", ("a", new() { N = "2" })),
                Key("t", ("a", S("3")), ("b", S("1"))),
                Key("t", ("a", S("3")), ("b", S("2"))),
                Key("t", ("b", B(1, 2))),
                Key("t", ("b", B(1, 3))),
                Key("t", ("c", S("0"))),
                Key("u", ("a", S("0"))),
            ];
            foreach (var order in new[] { new[] { 0, 1, 2, 3, 4, 5, 6, 7 }, [7, 6, 5, 4, 3, 2, 1, 0], [3, 5, 0, 7, 1, 6, 2, 4] })
            {
                var requests = Fake.Of<IRequestService>((_, _) => Task.FromResult(order
                    .Select(i => new ItemRequestDetail(keys[i], RequestAction.Put, null, [], []))
                    .ToImmutableList()));
                var locked = await LockOrder.GetAsync(requests, new TransactWriteItemsRequest(), default);
                Assert.AreEqual("0 1 2 3 4 5 6 7", string.Join(" ", locked.Select(i => order[i])));
            }
        }

        [TestMethod]
        [DataRow("", 1)]
        [DataRow(Failed, 1)]
        [DataRow("None " + Conflict, 5)]
        [DataRow(Conflict + " None", 5)]
        public async Task ReadsAreMadeAgainOnlyIfItemsAreBusy(string codes, int expected)
        {
            var requests = 0;
            var cancelled = Cancelled(codes.Split(' ', StringSplitOptions.RemoveEmptyEntries));
            var client = Fake.Of<IAmazonDynamoDB>((_, _) =>
            {
                requests++;
                return Task.FromException<TransactGetItemsResponse>(cancelled);
            });
            var clock = new TestClock();
            Assert.AreSame(cancelled, await Assert.ThrowsExceptionAsync<TransactionCanceledException>(
                () => client.TransactGetItemsWhenFreeAsync(new TransactGetItemsRequest(), clock, default)));
            Assert.AreEqual(expected, requests);

            AssertWaits(clock, expected - 1);
        }

        [TestMethod]
        [DataRow(true)]
        [DataRow(false)]
        public async Task TheReadsOfATransactionWaitWithTheirClock(bool isCommitted)
        {
            var clock = new TestClock();
            var client = Fake.Of<IAmazonDynamoDB>((_, _) => Task.FromException<TransactGetItemsResponse>(Cancelled(Conflict)));
            var store = Fake.Of<ITransactionStore>((_, _) => null);
            var requests = Fake.Of<IRequestService>((_, _) => null);
            var versioned = new VersionedItemStore(Fake.Options(new AmazonDynamoDBOptions()), requests, new TransactionServiceEvents(), store, client);
            var request = new TransactGetItemsRequest { TransactItems = [new TransactGetItem { Get = new Get { TableName = "t", Key = KeyOf("a") } }] };
            await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => isCommitted
                ? new CommittedIsolatedGetItemService(client, store, versioned, Fake.Of<IItemImageStore>((_, _) => null), requests, clock).TransactGetItemsAsync(request, default)
                : new UnCommittedIsolatedGetItemService(client, versioned, clock).TransactGetItemsAsync(request, default));
            AssertWaits(clock, 4);
        }

        [TestMethod]
        public void EachDelayIsTwiceTheLastAndDiffersBetweenCallers()
        {
            Assert.AreEqual("5 10 20 40", string.Join(" ", Enumerable.Range(1, 4).Select(i => BusyItems.GetDelay(i, 0).TotalMilliseconds)));
            Assert.AreEqual("10 20 40 80", string.Join(" ", Enumerable.Range(1, 4).Select(i => BusyItems.GetDelay(i, 0.5).TotalMilliseconds)));
        }

        [TestMethod]
        [DataRow("None None", 1)]
        [DataRow(Conflict + " None", 5)]
        public async Task ImagesAreSavedAgainOnlyIfItemsAreBusy(string codes, int expected)
        {
            var clock = new TestClock();
            var requests = 0;
            var client = Fake.Of<IAmazonDynamoDB>((_, _) =>
            {
                requests++;
                return Task.FromException<TransactWriteItemsResponse>(Cancelled(codes.Split(' ')));
            });
            var store = new DefaultItemImageStore(
                Fake.Options(new ItemImageStoreOptions { ItemImageTableName = "images" }),
                new TransactionServiceEvents(),
                client,
                Transactions(_ => throw new NotSupportedException()),
                clock);
            var image = new ItemRecord(Key("a"), []);
            await Assert.ThrowsExceptionAsync<TransactionCanceledException>(() => store.AddItemImagesAsync(new TransactionVersion("tx", 1), [image], default));
            Assert.AreEqual(expected, requests);
            AssertWaits(clock, expected - 1);

            var error = await Assert.ThrowsExceptionAsync<TransactionAssertionException>(() => store.GetItemImagesAsync(new TransactionVersion("tx", 0), default));
            Assert.AreEqual("Expected rid > 0", error.Message);
        }

        [TestMethod]
        public void AWriteOfNothingIsAnError()
        {
            var nothing = new TransactWriteItem();
            Assert.ThrowsException<NotSupportedException>(() => RequestService.GetConditionExpression(nothing));
        }

        private static void AssertWaits(TestClock clock, int expected)
        {
            Assert.AreEqual(expected, clock.Waits.Count);
            for (var i = 0; i < expected; i++)
            {
                Assert.IsTrue(clock.Waits[i] >= BusyItems.GetDelay(i + 1, 0) && clock.Waits[i] < BusyItems.GetDelay(i + 1, 1), $"Wait {i + 1} was {clock.Waits[i]}");
            }
        }

        private static ItemKey Key(string id)
        {
            return ItemKey.Create("t", ImmutableDictionary<string, AttributeValue>.Empty.Add("id", S(id)));
        }

        private static Dictionary<string, AttributeValue> KeyOf(string id)
        {
            return new() { ["id"] = S(id) };
        }

        private static Dictionary<string, AttributeValue> Locked(string id, string value, string transaction, bool isApplied)
        {
            var item = new Dictionary<string, AttributeValue> { ["id"] = S(id), ["v"] = S(value), [ItemAttributeName.TXID.Value] = S(transaction) };
            if (isApplied)
            {
                item.Add(ItemAttributeName.APPLIED.Value, S("1"));
            }

            return item;
        }

        private static CommittedIsolatedGetItemService Committed(
            List<string> log, Dictionary<string, AttributeValue>[][] tables, Dictionary<string, TransactionState> transactions, Func<ImmutableList<ItemRecord>> images)
        {
            var reads = 0;
            Dictionary<string, AttributeValue>? Find(Dictionary<string, AttributeValue> key)
            {
                return tables[Math.Min(reads, tables.Length - 1)].FirstOrDefault(i => i["id"].S == key["id"].S);
            }

            var client = Fake.Of<IAmazonDynamoDB>((_, args) =>
            {
                object response;
                switch (args[0])
                {
                    case GetItemRequest r:
                        log.Add($"{r.Key["id"].S} {r.ConsistentRead}");
                        response = Task.FromResult(new GetItemResponse { Item = Find(r.Key) });
                        break;
                    case BatchGetItemRequest r:
                        log.Add($"{string.Join("+", r.RequestItems["t"].Keys.Select(k => k["id"].S))} {r.RequestItems["t"].ConsistentRead}");
                        response = Task.FromResult(new BatchGetItemResponse { Responses = new() { ["t"] = [.. r.RequestItems["t"].Keys.Select(Find).OfType<Dictionary<string, AttributeValue>>()] } });
                        break;
                    case TransactGetItemsRequest r:
                        log.Add(string.Join("+", r.TransactItems.Select(i => i.Get.Key["id"].S)));
                        response = Task.FromResult(new TransactGetItemsResponse { Responses = [.. r.TransactItems.Select(i => new ItemResponse { Item = Find(i.Get.Key) })] });
                        break;
                    default:
                        throw new NotSupportedException();
                }

                reads++;
                return response;
            });
            var store = Fake.Of<ITransactionStore>((_, args) =>
            {
                Assert.AreEqual(true, args[1]);
                var id = ((TransactionId)args[0]!).Id;
                return transactions.TryGetValue(id, out var state)
                    ? Task.FromResult(new Transaction(id, state, 1, default, []))
                    : Task.FromException<Transaction>(new TransactionNotFoundException(id));
            });
            var requests = Fake.Of<IRequestService>((_, _) => Task.FromResult(
                ImmutableList.Create(new LockedItemRequestAction(Key("a"), 1, RequestAction.Put), new LockedItemRequestAction(Key("b"), 2, RequestAction.Put))));
            var versioned = new VersionedItemStore(Fake.Options(new AmazonDynamoDBOptions()), requests, new TransactionServiceEvents(), store, client);
            return new CommittedIsolatedGetItemService(client, store, versioned, Fake.Of<IItemImageStore>((_, _) => Task.FromResult(images())), requests);
        }

        private static async Task<string> ReadAsync(CommittedIsolatedGetItemService service, string method)
        {
            static string Show(Dictionary<string, AttributeValue> item)
            {
                return item.Count == 0 ? "-" : string.Concat(item.OrderBy(i => i.Key).Select(i => i.Value.S));
            }

            switch (method)
            {
                case "Get":
                    var item = await service.GetItemAsync(new GetItemRequest { TableName = "t", Key = KeyOf("a"), ConsistentRead = false }, default);
                    Assert.AreEqual(item.Item.Count > 0, item.IsItemSet);
                    return Show(item.Item);
                case "Batch":
                    var batch = await service.BatchGetItemAsync(new BatchGetItemRequest { RequestItems = new() { ["t"] = new() { Keys = [KeyOf("a"), KeyOf("b")], ConsistentRead = false } } }, default);
                    return string.Join(" ", batch.Responses["t"].Select(Show).Order());
                default:
                    var all = await service.TransactGetItemsAsync(new TransactGetItemsRequest { TransactItems = [.. "ab".Select(k => new TransactGetItem { Get = new Get { TableName = "t", Key = KeyOf($"{k}") } })] }, default);
                    return string.Join(" ", all.Responses.Select(r => Show(r.Item)));
            }
        }

        [TestMethod]
        [DataRow("Get", "a False", "a True")]
        [DataRow("Batch", "a+b False", "a True")]
        [DataRow("Transact", "a+b", "a+b")]
        public async Task ItemsAreReadUpToTenTimes(string method, string first, string others)
        {
            var log = new List<string>();
            var error = await Assert.ThrowsExceptionAsync<TransactionException>(
                () => ReadAsync(Committed(log, [[Locked("a", "x", "gone", true), KeyOf("b")]], [], () => []), method));
            Assert.AreEqual(("gone", "Ran out of attempts to get a committed image of the item"), (error.TxId, error.Message));
            Assert.AreEqual(string.Join(", ", Enumerable.Repeat(others, 9).Prepend(first)), string.Join(", ", log));

            error = await Assert.ThrowsExceptionAsync<TransactionException>(
                () => ReadAsync(Committed(log, [[Locked("a", "x", "gone", true), Locked("b", "x", "lost", true)]], [], () => []), method));
            Assert.AreEqual("gone", error.TxId);
        }

        [TestMethod]
        [DataRow("Get", "a", "ax", "a False, a True")]
        [DataRow("Batch", "a", "ax b", "a+b False, a True")]
        [DataRow("Transact", "a", "ax b", "a+b, a+b")]
        [DataRow("Transact", "b", "a bx", "a+b, a+b")]
        public async Task AnItemIsReadAgainIfItsTransactionHasCommitted(string method, string id, string expected, string expectedLog)
        {
            var log = new List<string>();
            var other = KeyOf(id == "a" ? "b" : "a");
            var service = Committed(log, [[Locked(id, "x", "tx", true), other]], new() { ["tx"] = TransactionState.Committed }, () => []);
            Assert.AreEqual(expected, await ReadAsync(service, method));
            Assert.AreEqual(expectedLog, string.Join(", ", log));
        }

        [TestMethod]
        [DataRow("Get", "aold", "a False, a True")]
        [DataRow("Batch", "aold b", "a+b False, a True")]
        [DataRow("Transact", "aold b", "a+b, a+b")]
        public async Task TheImageOfTheItemItselfIsUsed(string method, string expected, string expectedLog)
        {
            var (log, asked) = (new List<string>(), 0);
            static ItemRecord Image(string id, string value)
            {
                return new(Key(id), KeyOf(id).Append(new("v", S(value))).ToImmutableDictionary(k => k.Key, v => ImmutableAttributeValue.Create(v.Value)));
            }

            var service = Committed(
                log,
                [[Locked("a", "new", "tx", true), KeyOf("b")]],
                new() { ["tx"] = TransactionState.Active },
                () => ++asked == 1 ? [Image("b", "wrong")] : [Image("b", "wrong"), Image("a", "old")]);
            Assert.AreEqual(expected, await ReadAsync(service, method));
            Assert.AreEqual(expectedLog, string.Join(", ", log));
        }

        [TestMethod]
        public async Task ItemsThatDoNotExistAreEmpty()
        {
            Assert.AreEqual("-", await ReadAsync(Committed([], [[]], [], () => []), "Get"));
            Assert.AreEqual("a", await ReadAsync(Committed([], [[KeyOf("a")]], [], () => []), "Get"));
            Assert.AreEqual("a", await ReadAsync(Committed([], [[KeyOf("a")]], [], () => []), "Batch"));
            Assert.AreEqual("a -", await ReadAsync(Committed([], [[KeyOf("a")]], [], () => []), "Transact"));
        }

        [TestMethod]
        public async Task UncommittedReadsLeaveOutItemsThatDoNotExist()
        {
            var placeholder = Locked("p", "x", "tx", false);
            placeholder.Add(ItemAttributeName.TRANSIENT.Value, S("1"));
            var client = Fake.Of<IAmazonDynamoDB>((_, args) => args[0] switch
            {
                GetItemRequest r => Task.FromResult(new GetItemResponse { Item = r.Key["id"].S == "p" ? placeholder : r.Key["id"].S == "a" ? KeyOf("a") : null }),
                BatchGetItemRequest => Task.FromResult(new BatchGetItemResponse { Responses = new() { ["t"] = [placeholder, KeyOf("a")] } }),
                _ => throw new NotSupportedException(),
            });
            var versioned = new VersionedItemStore(
                Fake.Options(new AmazonDynamoDBOptions()), Fake.Of<IRequestService>((_, _) => null), new TransactionServiceEvents(), Fake.Of<ITransactionStore>((_, _) => null), client);
            var service = new UnCommittedIsolatedGetItemService(client, versioned);
            foreach (var id in new[] { "p", "a", "b" })
            {
                var response = await service.GetItemAsync(new GetItemRequest { TableName = "t", Key = KeyOf(id) }, default);
                Assert.AreEqual((id == "a", id == "a" ? 1 : 0), (response.IsItemSet, response.Item.Count));
            }

            var batch = await service.BatchGetItemAsync(new BatchGetItemRequest { RequestItems = new() { ["t"] = new() { Keys = [KeyOf("p"), KeyOf("a")] } } }, default);
            Assert.AreEqual("a", batch.Responses["t"].Single()["id"].S);
        }
    }
}
