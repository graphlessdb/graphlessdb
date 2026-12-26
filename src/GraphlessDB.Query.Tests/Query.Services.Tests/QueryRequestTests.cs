/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using GraphlessDB.Collections;
using GraphlessDB.Domain.Graph;
using GraphlessDB.Domain.Graph.Services;
using GraphlessDB.Storage;
using GraphlessDB.Storage.Services;
using GraphlessDB.Tests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.VisualStudio.TestTools.UnitTesting;

namespace GraphlessDB.Query.Services.Tests
{
    /// <summary>
    /// Exactly which requests each query makes to the graph, and what it does with unusual answers and cursors.
    /// src/Verification/tla/QueryCalls.tla specifies the order of the requests.
    /// </summary>
    [TestClass]
    public sealed partial class QueryRequestTests : IDisposable
    {
        private const string Likes = nameof(UserLikesUserEdge);

        private readonly List<string> _requests = [];
        private readonly MessageLog _messages = new();
        private readonly GraphCursorSerializationService _cursors = new();
        private readonly ServiceProvider _services;

        // Changes what is answered, if it is for a request of this type
        private Func<object, object, object> _change = (_, answer) => answer;
        private Action _onAnswer = () => { };

        public QueryRequestTests()
        {
            var services = new ServiceCollection()
                .AddGraphlessDBGraphOptions(o => (o.TableName, o.GraphName, o.PartitionCount) = ("t", "g", 1))
                .AddGraphEntityTypeNativeServiceOptions(o =>
                {
                    foreach (var type in new[] { typeof(Car), typeof(User), typeof(UserLikesUserEdge), typeof(UserOwnsCarEdge) })
                    {
                        o.TypeMappings.Add(type.Name, type);
                    }
                })
                .AddGraphlessDBEntitySerializerOptions(o => o.JsonContext = GraphlessDBTestContext.Default)
                .AddLogging(builder => builder.ClearProviders().AddProvider(_messages))
                .AddGraphlessDBWithInMemoryDB()
                .AddSingleton<IGraphSettingsService, GraphDBSettingsService>()
                .AddSingleton<IGraphQueryablePropertyService, TestGraphGraphQueryablePropertyService>();
            Decorate<IGraphQueryService>(services, (method, args, call) => method.Name switch
            {
                nameof(IGraphQueryService.PutAsync) or nameof(IGraphQueryService.ClearAsync) => call(),
                _ => typeof(QueryRequestTests)
                    .GetMethod(nameof(AnswerAsync), BindingFlags.Instance | BindingFlags.NonPublic)!
                    .MakeGenericMethod(method.ReturnType.GenericTypeArguments[0])
                    .Invoke(this, [method.Name, args[0], call]),
            });
            Decorate<IRDFTripleStore>(services, (method, args, call) =>
            {
                if (method.Name == nameof(IRDFTripleStore.RunHouseKeepingAsync))
                {
                    _requests.Add($"housekeeping{(((CancellationToken)args[0]!).CanBeCanceled ? " that can be cancelled" : string.Empty)}");
                }

                return call();
            });
            _services = services.BuildServiceProvider();
        }

        public void Dispose()
        {
            _services.Dispose();
            _messages.Dispose();
        }

        private static void Decorate<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.All)] T>(IServiceCollection services, Func<MethodInfo, object?[], Func<object?>, object?> onCall)
            where T : class
        {
            var type = services.Last(s => s.ServiceType == typeof(T)).ImplementationType!;
            services.AddScoped(provider =>
            {
                var proxy = DispatchProxy.Create<T, Proxy>();
                var inner = ActivatorUtilities.CreateInstance(provider, type);
                ((Proxy)(object)proxy).OnCall = (method, args) => onCall(method, args, () => method.Invoke(inner, args));
                return proxy;
            });
        }

        private async Task<T> AnswerAsync<T>(string method, object request, Func<object?> call)
            where T : class
        {
            _requests.Add(Describe(method, request));
            var answer = (T)_change(request, await (Task<T>)call()!);
            _onAnswer();
            return answer;
        }

        private string Describe(string method, object request)
        {
            static string Consistent(bool value)
            {
                return value ? " consistent" : string.Empty;
            }

            string Page(ConnectionArguments page)
            {
                return page.First != null
                            ? $"first {page.First}{(page.After == null ? "" : $" after {Describe(page.After)}")}"
                            : $"last {page.Last}{(page.Before == null ? "" : $" before {Describe(page.Before)}")}";
            }

            static string Direction(bool isDescending)
            {
                return isDescending ? "down" : "up";
            }

            return request switch
            {
                TryGetNodesRequest r => $"nodes {string.Join(",", r.Ids.Select(Name))}{Consistent(r.ConsistentRead)}",
                TryGetVersionedNodesRequest r => $"versions {string.Join(",", r.Keys.Select(k => $"{Name(k.Id)}@{k.Version}"))}{Consistent(r.ConsistentRead)}",
                TryGetEdgesRequest r => $"edges {string.Join(",", r.Keys.Select(k => $"{Name(k.InId)}>{Name(k.OutId)}"))}{Consistent(r.ConsistentRead)}",
                GetConnectionByTypeRequest r => $"{r.TypeName} {Page(r.ConnectionArguments)}{Consistent(r.ConsistentRead)}",
                GetConnectionByTypeAndPropertyNameRequest r =>
                    $"{r.TypeName} by {r.PropertyName} {Direction(r.OrderDesc)} {Page(r.ConnectionArguments)}{Consistent(r.ConsistentRead)}",
                GetConnectionByTypePropertyNameAndValueRequest r =>
                    $"{r.TypeName} by {r.PropertyName} {Direction(r.OrderDesc)} {r.PropertyOperator} {r.PropertyValue} {Page(r.ConnectionArguments)}{Consistent(r.ConsistentRead)}",
                GetConnectionByTypePropertyNameAndValuesRequest r =>
                    $"{r.TypeName} by {r.PropertyName} {Direction(r.OrderDesc)} {r.PropertyOperator} {string.Join("|", r.PropertyValues)} {Page(r.ConnectionArguments)}{Consistent(r.ConsistentRead)}",
                ToEdgeQueryRequest r => $"{method[3..^"ToEdgeConnectionAsync".Length]} {r.EdgeTypeName ?? "any"} of {r.NodeTypeName} {string.Join(",", r.NodeConnection.Edges.Select(e => Name(e.Node.Id)))}"
                    + $"{(r.OrderBy == null ? "" : $" by {r.OrderBy.PropertyName} {r.OrderBy.Direction}")}{(r.FilterBy == null ? "" : $" {r.FilterBy.PropertyName} {r.FilterBy.PropertyOperator} {r.FilterBy.PropertyValue}")}"
                    + $" {Page(r.ConnectionArguments!)}{Consistent(r.ConsistentRead)}",
                _ => throw new NotSupportedException(),
            };
        }

        private string Describe(string cursor)
        {
            return Describe(_cursors.Deserialize(cursor));
        }

        private static string Describe(Cursor cursor)
        {
            var node = cursor.GetRootNode();
            var text = node switch
            {
                { HasType: { } c } => Name(c.Subject),
                { HasProp: { } c } => Name(c.Subject),
                { HasInEdge: { } c } => $"{Name(c.Subject)}>{Name(c.NodeOutId)}",
                { HasInEdgeProp: { } c } => $"{Name(c.Subject)}>{Name(c.NodeOutId)}",
                { HasOutEdge: { } c } => $"{Name(c.Subject)}<{Name(c.NodeInId)}",
                { HasOutEdgeProp: { } c } => $"{Name(c.Subject)}<{Name(c.NodeInId)}",
                { Indexed: { } c } => $"#{c.Index}",
                _ => "-",
            };
            var children = cursor.GetSubTrees(cursor.GetRootKey());
            return children.IsEmpty ? text : $"{text}({string.Join(" ", children.Select(Describe))})";
        }

        private static string Name(string id)
        {
            return GlobalId.Parse(id).Id;
        }

        private static User NewUser(string id, string? name = null)
        {
            var time = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);
            return new User(GlobalId.Get<User>(id), VersionDetail.New, time, time, DateTime.MinValue, name ?? id);
        }

        private static UserLikesUserEdge NewEdge(User from, User to)
        {
            return new UserLikesUserEdge(from.CreatedAt, from.UpdatedAt, DateTime.MinValue, from.Id, to.Id, from.Username, to.Username);
        }

        private async Task PutAsync(params IEntity[] entities)
        {
            using var scope = _services.CreateScope();
            await scope.GraphDB().Graph<TestGraph>().Put(entities).WithNoEdgeChecksForAllNodes().ExecuteAsync(CancellationToken.None);
        }

        // a, b, c and d, where each likes those after it
        private async Task<User[]> PutFourAsync()
        {
            var users = "abcd".Select(n => NewUser($"{n}")).ToArray();
            await PutAsync([.. users, .. users.SelectMany((from, i) => users.Skip(i + 1).Select(to => NewEdge(from, to)))]);
            return users;
        }

        private async Task<T> RunAsync<T>(Func<FluentGraphQuery<TestGraph>, Task<T>> run, params string[] expected)
        {
            _requests.Clear();
            using var scope = _services.CreateScope();
            var result = await run(scope.GraphDB().Graph<TestGraph>());
            AssertRequests(expected);
            return result;
        }

        private async Task FailAsync<TError>(string message, Func<FluentGraphQuery<TestGraph>, Task> run, params string[] expected)
            where TError : Exception
        {
            _requests.Clear();
            using var scope = _services.CreateScope();
            var error = await Assert.ThrowsExceptionAsync<TError>(() => run(scope.GraphDB().Graph<TestGraph>()));
            Assert.AreEqual(message, error.Message);
            AssertRequests(expected);
        }

        private void AssertRequests(string[] expected)
        {
            Assert.AreEqual(string.Join("\n", expected), string.Join("\n", _requests));
        }

        // What a page has, and whether there is more either way
        private static void AssertPage<T>(string expected, Connection<RelayEdge<T>, T> actual)
        {
            var items = actual.Edges.Select(e => e.Node switch
            {
                INode node => Name(node.Id),
                IEdge edge => $"{Name(edge.InId)}>{Name(edge.OutId)}",
                _ => throw new NotSupportedException(),
            });
            Assert.AreEqual(expected, $"{(actual.PageInfo.HasPreviousPage ? "..." : "")}{string.Join(" ", items)}{(actual.PageInfo.HasNextPage ? "..." : "")}");
            Assert.AreEqual(actual.Edges.FirstOrDefault()?.Cursor ?? string.Empty, actual.PageInfo.StartCursor);
            Assert.AreEqual(actual.Edges.LastOrDefault()?.Cursor ?? string.Empty, actual.PageInfo.EndCursor);
        }

        private static Func<ImmutableTree<string, GraphQueryNode>, ImmutableTree<string, GraphQueryNode>> With(ConnectionArguments page, int others = 25, int filtered = 25)
        {
            return q => q.WithConnectionArguments(page).WithIntermediateConnectionSize(others).WithPreFilteredConnectionSize(filtered);
        }

        private static ConnectionArguments First(int count, string? after = null)
        {
            return ConnectionArguments.GetFirst(count, after);
        }

        private static ConnectionArguments Last(int count, string? before = null)
        {
            return ConnectionArguments.GetLast(count, before);
        }

#pragma warning disable CA1852 // Reason: DispatchProxy makes a subclass at run time.
        private class Proxy : DispatchProxy
#pragma warning restore CA1852
        {
            public Func<MethodInfo, object?[], object?> OnCall { get; set; } = (_, _) => null;

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                return OnCall(targetMethod!, args!);
            }
        }
    }
}
