/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Query;
using GraphlessDB.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Tests
{
#pragma warning disable CA5394 // Not used for security
    public abstract partial class GraphContractTests
    {
        private static readonly string[] s_kinds = ["In", "Out", "InAndOut"];

        private sealed record Model(ImmutableList<User> Users, ImmutableList<UserLikesUserEdge> Edges);

        // What a query should give, from plain lists.
        //   Ordered:    the order is known. Otherwise it is any that stays the same.
        //   HasRepeats: a node that was on one page can be on another, as the cursor does not say which have been returned
        private sealed record NodesQuery(
            string Text,
            Func<FluentGraphQuery<TestGraph>, FluentNodeConnectionQuery<TestGraph, User>> Build,
            Func<Model, IEnumerable<User>> Expected,
            bool Ordered,
            bool HasRepeats,
            bool HasZip);

        private sealed record EdgesQuery(
            string Text,
            Func<FluentGraphQuery<TestGraph>, FluentEdgeConnectionQuery<TestGraph, UserLikesUserEdge, User, User>> Build,
            Func<Model, IEnumerable<UserLikesUserEdge>> Expected,
            bool Ordered,
            bool HasRepeats,
            bool HasZip);

        /// <summary>
        /// How many random graphs to query in each part
        /// </summary>
        protected virtual int RandomGraphCount => 150;

        [TestMethod]
        [DataRow(0)]
        [DataRow(1)]
        [DataRow(2)]
        [DataRow(3)]
        public async Task RandomQueriesGiveTheSameItemsAsListsDo(int part)
        {
            var errors = new List<string>();
            for (var seed = part * 100000; seed < (part * 100000) + RandomGraphCount; seed++)
            {
                var random = new Random(seed);
                _graphName = $"g{seed}";
                var services = CreateServices(random.Next(1, 3));
                var model = await CreateModelAsync(services, random, _graphName);
                for (var i = 0; i < 12; i++)
                {
                    var depth = random.Next(0, 3);
                    var isNodes = random.Next(2) == 0;
                    var nodes = isNodes ? RandomNodes(random, model, depth) : null;
                    var edges = isNodes ? null : RandomEdges(random, model, depth);
                    var (page, intermediate, filtered) = (random.Next(1, 4), random.Next(1, 4), random.Next(1, 4));
                    var error = await CheckAsync(services, model, nodes, edges, page, intermediate, filtered, random.Next(6));
                    if (error != null)
                    {
                        errors.Add($"Seed {seed}/{i}, pages of {page}, {intermediate} and {filtered}: {nodes?.Text ?? edges!.Text}: {error}");
                    }
                }
            }

            Assert.AreEqual(0, errors.Count, $"{errors.Count} errors:\n{string.Join("\n", errors.OrderBy(e => e.Length).Take(10))}");
        }

        private static async Task<Model> CreateModelAsync(ServiceProvider services, Random random, string prefix)
        {
            var names = new[] { "a", "ab", "abc", "b", "ba", "c" };
            var users = Enumerable.Range(0, random.Next(0, 6)).Select(i => NewUser(names[random.Next(names.Length)], $"{prefix}id{i}")).ToImmutableList();
            if (!users.IsEmpty)
            {
                await PutAsync(services, [.. users]);
            }

            var edges = users
                .SelectMany(a => users.Select(b => (a, b)))
                .Where(_ => random.Next(3) == 0)
                .Select(p => UserLikesUserEdge.New(p.a, p.b))
                .ToImmutableList();
            if (!edges.IsEmpty)
            {
                await PutWithoutChecksAsync(services, [.. edges]);
            }

            return new Model(users, edges);
        }

        private static NodesQuery RandomNodes(Random random, Model model, int depth)
        {
            if (depth == 0)
            {
                var direction = Direction(random);
                var filter = RandomFilter(random);
                return new(
                    $"Users({direction},{filter?.Text})",
                    g => g.Users(
                        direction == null ? null : new UserOrder { Username = direction },
                        filter == null ? null : new UserFilter { Username = filter.Value.Filter() }),
                    m => Sort(m.Users.Where(u => filter?.Match(u.Username) ?? true), u => u.Username, u => u.Id, direction),
                    direction != null,
                    false,
                    false);
            }

            switch (random.Next(6))
            {
                case 0:
                    var inner = RandomNodes(random, model, depth - 1);
                    var name = "abc"[random.Next(3)];
                    return new(
                        $"{inner.Text}.Where({name})",
                        g => inner.Build(g).Where(c => c.Item.Node.Username.Contains(name, StringComparison.Ordinal)),
                        m => inner.Expected(m).Where(u => u.Username.Contains(name, StringComparison.Ordinal)),
                        inner.Ordered,
                        inner.HasRepeats,
                        inner.HasZip);
                case 1:
                    var left = RandomNodes(random, model, depth - 1);
                    var right = RandomNodes(random, model, random.Next(depth));
                    return new(
                        $"{left.Text}.Zip({right.Text})",
                        g => left.Build(g).Zip(right.Build(g)),
                        m => Zip([.. left.Expected(m)], [.. right.Expected(m)]).DistinctBy(u => u.Id),
                        // A node that is repeated in a zip changes whose turn it is
                        left.Ordered && right.Ordered && !left.HasRepeats && !right.HasRepeats,
                        true,
                        true);
                default:
                    var edges = RandomEdges(random, model, depth - 1);
                    var kind = random.Next(3);
                    return new(
                        $"{edges.Text}.{s_kinds[kind]}",
                        g => kind switch
                        {
                            0 => edges.Build(g).InFromEdges(),
                            1 => edges.Build(g).OutFromEdges(),
                            _ => edges.Build(g).InAndOutFromEdges(),
                        },
                        m => edges.Expected(m)
                            .SelectMany(e => kind switch { 0 => new[] { e.InId }, 1 => [e.OutId], _ => [e.InId, e.OutId] })
                            .Distinct()
                            .Select(id => m.Users.Single(u => u.Id == id)),
                        edges.Ordered,
                        true,
                        edges.HasZip);
            }
        }

        private static EdgesQuery RandomEdges(Random random, Model model, int depth)
        {
            if (depth > 0 && random.Next(4) == 0)
            {
                var inner = RandomEdges(random, model, depth - 1);
                var name = "abc"[random.Next(3)];
                return new(
                    $"{inner.Text}.Where({name})",
                    g => inner.Build(g).Where(c => c.Item.Node.LikesUsername.Contains(name, StringComparison.Ordinal)),
                    m => inner.Expected(m).Where(u => u.LikesUsername.Contains(name, StringComparison.Ordinal)),
                    inner.Ordered,
                    inner.HasRepeats,
                    inner.HasZip);
            }

            var direction = Direction(random);
            var filter = RandomFilter(random);
            var kind = random.Next(3);
            var byLikes = random.Next(2) == 0;
            var filterLikes = random.Next(2) == 0;
            Func<FluentGraphQuery<TestGraph>, FluentEdgeConnectionQuery<TestGraph, UserLikesUserEdge, User, User>> build;
            Func<Model, IEnumerable<User>> parents;
            string text;
            bool ordered;
            var (hasRepeats, hasZip) = (false, false);
            UserLikesUserEdgeOrder? Order()
            {
                return direction == null ? null : byLikes ? new() { LikesUsername = direction } : new() { LikedByUsername = direction };
            }

            UserLikesUserEdgeFilter? EdgeFilter()
            {
                return filter == null ? null : filterLikes ? new() { LikesUsername = filter.Value.Filter() } : new() { LikedByUsername = filter.Value.Filter() };
            }

            if (!model.Users.IsEmpty && random.Next(3) == 0)
            {
                var user = model.Users[random.Next(model.Users.Count)];
                FluentNodeQuery<TestGraph, User> Node(FluentGraphQuery<TestGraph> g)
                {
                    return g.User(user.Id);
                }

                build = g => kind switch
                {
                    0 => Node(g).InToEdges<UserLikesUserEdge, User>(c => c with { Order = Order(), Filter = EdgeFilter() }),
                    1 => Node(g).OutToEdges<UserLikesUserEdge, User>(c => c with { Order = Order(), Filter = EdgeFilter() }),
                    _ => Node(g).InAndOutToEdges<UserLikesUserEdge>(c => c with { Order = Order(), Filter = EdgeFilter() }),
                };
                parents = m => [user];
                text = $"User({user.Id})";
                ordered = true;
            }
            else
            {
                var nodes = RandomNodes(random, model, depth);
                var first = nodes.Ordered && random.Next(4) == 0;
                build = g => (kind, first) switch
                {
                    (0, false) => nodes.Build(g).InToEdges<UserLikesUserEdge, User>(c => c with { Order = Order(), Filter = EdgeFilter() }),
                    (1, false) => nodes.Build(g).OutToEdges<UserLikesUserEdge, User>(c => c with { Order = Order(), Filter = EdgeFilter() }),
                    (_, false) => nodes.Build(g).InAndOutToEdges<UserLikesUserEdge>(c => c with { Order = Order(), Filter = EdgeFilter() }),
                    (0, true) => nodes.Build(g).FirstOrDefault().InToEdges<UserLikesUserEdge, User>(c => c with { Order = Order(), Filter = EdgeFilter() }),
                    (1, true) => nodes.Build(g).FirstOrDefault().OutToEdges<UserLikesUserEdge, User>(c => c with { Order = Order(), Filter = EdgeFilter() }),
                    (_, true) => nodes.Build(g).FirstOrDefault().InAndOutToEdges<UserLikesUserEdge>(c => c with { Order = Order(), Filter = EdgeFilter() }),
                };
                parents = m => first ? nodes.Expected(m).Take(1) : nodes.Expected(m);
                text = first ? $"{nodes.Text}.FirstOrDefault" : nodes.Text;
                ordered = nodes.Ordered;
                (hasRepeats, hasZip) = (nodes.HasRepeats && !first, nodes.HasZip);
            }

            return new(
                $"{text}.{s_kinds[kind]}ToEdges({(direction == null ? "" : byLikes ? "Likes " : "LikedBy ")}{direction},{(filter == null ? "" : filterLikes ? "Likes " : "LikedBy ")}{filter?.Text})",
                build,
                m => parents(m).SelectMany(p => Sort(
                    m.Edges
                        .Where(e => (kind != 1 && e.InId == p.Id) || (kind != 0 && e.OutId == p.Id))
                        .Where(e => filter?.Match(filterLikes ? e.LikesUsername : e.LikedByUsername) ?? true),
                    e => byLikes ? e.LikesUsername : e.LikedByUsername,
                    e => e.InId + e.OutId,
                    direction)),
                ordered && direction != null,
                hasRepeats,
                hasZip);
        }

        private static OrderDirection? Direction(Random random)
        {
            return random.Next(3) switch { 0 => null, 1 => OrderDirection.Asc, _ => OrderDirection.Desc };
        }

        private static (string Text, Func<StringFilter> Filter, Func<string, bool> Match)? RandomFilter(Random random)
        {
            var value = new[] { "a", "ab", "b", "z" }[random.Next(4)];
            return random.Next(12) switch
            {
                0 => ($"eq {value}", () => new StringFilter { Eq = value }, v => v == value),
                1 => ($"begins {value}", () => new StringFilter { BeginsWith = value }, v => v.StartsWith(value, StringComparison.Ordinal)),
                2 => ($"any {value},ba", () => new StringFilter { BeginsWithAny = [value, "ba"] }, v => v.StartsWith(value, StringComparison.Ordinal) || v.StartsWith("ba", StringComparison.Ordinal)),
                3 => ($"ne {value}", () => new StringFilter { Ne = value }, v => v != value),
                4 => ($"contains {value}", () => new StringFilter { Contains = value }, v => v.Contains(value, StringComparison.Ordinal)),
                5 => ($"gt {value}", () => new StringFilter { Gt = value }, v => string.CompareOrdinal(v, value) > 0),
                6 => ($"lt {value}", () => new StringFilter { Lt = value }, v => string.CompareOrdinal(v, value) < 0),
                7 => ($"ge {value}", () => new StringFilter { Ge = value }, v => string.CompareOrdinal(v, value) >= 0),
                8 => ($"le {value}", () => new StringFilter { Le = value }, v => string.CompareOrdinal(v, value) <= 0),
                _ => null,
            };
        }

        private static IEnumerable<User> Zip(ImmutableList<User> first, ImmutableList<User> second)
        {
            return Enumerable
                .Range(0, Math.Max(first.Count, second.Count))
                .SelectMany(i => first.Skip(i).Take(1).Concat(second.Skip(i).Take(1)));
        }

        private static IEnumerable<T> Sort<T>(IEnumerable<T> items, Func<T, string> value, Func<T, string> id, OrderDirection? direction)
        {
            var sorted = items.OrderBy(value, StringComparer.Ordinal).ThenBy(id, StringComparer.Ordinal);
            return direction == OrderDirection.Desc ? sorted.Reverse() : sorted;
        }

        private static async Task<string?> CheckAsync(
            ServiceProvider services, Model model, NodesQuery? nodes, EdgesQuery? edges, int pageSize, int intermediateSize, int filteredSize, int use)
        {
            using var cancel = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            var ordered = nodes?.Ordered ?? edges!.Ordered;
            var hasRepeats = nodes?.HasRepeats ?? edges!.HasRepeats;
            var forward = use != 5 || (nodes?.HasZip ?? edges!.HasZip);
            var expected = nodes != null
                ? nodes.Expected(model).Select(Describe).ToList()
                : [.. edges!.Expected(model).Select(Describe)];
            var actual = new List<string>();
            string Different(string what)
            {
                return $"{what}: {string.Join(",", actual)} but expected {string.Join(",", expected)}";
            }

            ImmutableTree<string, GraphQueryNode> Configure(ImmutableTree<string, GraphQueryNode> query)
            {
                return query
                .WithConsistentRead(true)
                .WithIntermediateConnectionSize(intermediateSize)
                .WithPreFilteredConnectionSize(filteredSize);
            }

            async Task<T> RunQueryAsync<T>(Func<FluentGraphQuery<TestGraph>, Task<T>> run)
            {
                using var scope = services.CreateScope();
                return await run(scope.GraphDB().Graph<TestGraph>());
            }

            try
            {
                if (use == 0)
                {
                    var any = await RunQueryAsync(g => nodes != null ? nodes.Build(g).AnyAsync(true, cancel.Token) : edges!.Build(g).AnyAsync(true, cancel.Token));
                    return any == (expected.Count > 0) ? null : Different($"Any is {any}");
                }

                if (use == 1)
                {
                    var first = nodes != null
                        ? await RunQueryAsync(g => nodes.Build(g).FirstOrDefault().GetAsync(Configure, cancel.Token)) is { } node ? Describe(node) : null
                        : await RunQueryAsync(g => edges!.Build(g).FirstOrDefault().GetAsync(Configure, cancel.Token)) is { } edge ? Describe(edge) : null;
                    return ordered ? first == expected.FirstOrDefault() ? null : Different($"First is {first}")
                        : first == null ? expected.Count == 0 ? null : Different("There is no first")
                        : expected.Contains(first) ? null : Different($"First is {first}");
                }

                if (use == 2)
                {
                    string? single;
                    try
                    {
                        single = nodes != null
                            ? await RunQueryAsync(g => nodes.Build(g).SingleOrDefault().GetAsync(Configure, cancel.Token)) is { } node ? Describe(node) : null
                            : await RunQueryAsync(g => edges!.Build(g).SingleOrDefault().GetAsync(Configure, cancel.Token)) is { } edge ? Describe(edge) : null;
                    }
                    catch (GraphlessDBOperationException ex) when (ex.Message.Contains("more than a single", StringComparison.Ordinal))
                    {
                        single = "many";
                    }

                    return single == (expected.Count > 1 ? "many" : expected.SingleOrDefault()) ? null : Different($"Single is {single}");
                }

                string? cursor = null;
                for (var pages = 0; ; pages++)
                {
                    if (pages > 2000)
                    {
                        return Different("The pages never end");
                    }

                    var page = forward ? ConnectionArguments.GetFirst(pageSize, cursor) : ConnectionArguments.GetLast(pageSize, cursor);
                    var (info, items) = nodes != null
                        ? await RunQueryAsync(async g => ToPage(await nodes.Build(g).GetAsync(c => Configure(c.WithConnectionArguments(page)), cancel.Token), Describe))
                        : await RunQueryAsync(async g => ToPage(await edges!.Build(g).GetAsync(c => Configure(c.WithConnectionArguments(page)), cancel.Token), Describe));
                    actual.AddRange(items);
                    if (nodes != null && items.Distinct().Count() < items.Count)
                    {
                        return Different($"A page has a node twice, {string.Join(",", items)}");
                    }

                    var hasMore = forward ? info.HasNextPage : info.HasPreviousPage;
                    if (hasMore ? items.Count != pageSize : items.Count > pageSize || (items.Count == 0 && pages > 0))
                    {
                        return Different($"A page has {items.Count} items, and more to come is {hasMore}");
                    }

                    if (!hasMore)
                    {
                        break;
                    }

                    cursor = info.EndCursor;
                }
            }
            catch (Exception ex) when (ex is not AssertFailedException)
            {
                return Different($"{ex.GetType().Name}: {ex.Message}");
            }

            if (!forward)
            {
                expected.Reverse();
            }

            // Backward, the first of several edges to a node is another one
            ordered &= forward || !hasRepeats;
            if (hasRepeats)
            {
                (expected, var distinct) = ([.. expected.Distinct()], actual.Distinct().ToList());
                return (ordered ? expected.SequenceEqual(distinct) : expected.ToHashSet().SetEquals(distinct)) ? null : Different("Items");
            }

            return (ordered ? expected.SequenceEqual(actual) : Show(expected) == Show(actual)) ? null : Different("Items");
        }

        private static (PageInfo Info, ImmutableList<string> Items) ToPage<T>(Connection<RelayEdge<T>, T> connection, Func<T, string> describe)
            where T : class
        {
            return (connection.PageInfo, connection.Edges.Select(e => describe(e.Node)).ToImmutableList());
        }

        private static string Describe(User user)
        {
            return $"{user.Username}/{GlobalId.Parse(user.Id).Id}";
        }

        private static string Describe(UserLikesUserEdge edge)
        {
            return $"{edge.LikedByUsername}/{GlobalId.Parse(edge.InId).Id}>{edge.LikesUsername}/{GlobalId.Parse(edge.OutId).Id}";
        }
    }
#pragma warning restore CA5394
}
