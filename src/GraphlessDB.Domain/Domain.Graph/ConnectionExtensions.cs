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
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using GraphlessDB.Storage;
using GraphlessDB.Verified.GraphDecision;
using GraphDecisions = GraphlessDB.Verified.GraphDecision.__default;

namespace GraphlessDB.Domain.Graph
{
    public static class ConnectionExtensions
    {
        public static Connection<RelayEdge<T>, T> AsType<T>(this Connection<RelayEdge<INode>, INode> connection)
            where T : INode
        {
            return new Connection<RelayEdge<T>, T>(
                [.. connection.Edges.Select(e => e.AsType<T>())],
                connection.PageInfo);
        }

        public static Connection<RelayEdge<T>, T> AsType<T>(this Connection<RelayEdge<IEdge>, IEdge> connection)
            where T : IEdge
        {
            return new Connection<RelayEdge<T>, T>(
                [.. connection.Edges.Select(e => e.AsType<T>())],
                connection.PageInfo);
        }

        /// <summary>
        /// The item with the cursor and those after it. This and the three like it are for a page that is in order, as read
        /// with <see cref="ConnectionArguments.First"/>. What they leave out is on the previous or next page.
        /// </summary>
        public static Connection<RelayEdge<T>, T> FromCursorInclusive<T>(this Connection<RelayEdge<T>, T> source, string cursor)
        {
            return From(source, IndexOf(source, cursor));
        }

        /// <summary>
        /// Those after the item with the cursor.
        /// </summary>
        public static Connection<RelayEdge<T>, T> FromCursorExclusive<T>(this Connection<RelayEdge<T>, T> source, string cursor)
        {
            return From(source, IndexOf(source, cursor) + 1);
        }

        /// <summary>
        /// The item with the cursor and those before it.
        /// </summary>
        public static Connection<RelayEdge<T>, T> ToCursorInclusive<T>(this Connection<RelayEdge<T>, T> source, string cursor)
        {
            return To(source, IndexOf(source, cursor) + 1);
        }

        /// <summary>
        /// Those before the item with the cursor.
        /// </summary>
        public static Connection<RelayEdge<T>, T> ToCursorExclusive<T>(this Connection<RelayEdge<T>, T> source, string cursor)
        {
            return To(source, IndexOf(source, cursor));
        }

        private static int IndexOf<TEdge, TNode>(Connection<TEdge, TNode> source, string cursor)
            where TEdge : IRelayEdge<TNode>
        {
            if (source.Edges.Count(e => e.Cursor == cursor) > 1)
            {
                throw new GraphlessDBOperationException("Should not be duplicate cursors");
            }

            var index = source.Edges.FindIndex(e => e.Cursor == cursor);
            return index < 0 ? throw new GraphlessDBOperationException("Matching cursor not found") : index;
        }

        private static Connection<TEdge, TNode> From<TEdge, TNode>(Connection<TEdge, TNode> source, int index)
            where TEdge : IRelayEdge<TNode>
        {
            return ToPart(source, [.. source.Edges.Skip(index)], false);
        }

        private static Connection<TEdge, TNode> To<TEdge, TNode>(Connection<TEdge, TNode> source, int count)
            where TEdge : IRelayEdge<TNode>
        {
            return ToPart(source, [.. source.Edges.Take(count)], true);
        }

        // Some of the edges, where any that were left out are on the next page or else the previous one
        private static Connection<TEdge, TNode> ToPart<TEdge, TNode>(Connection<TEdge, TNode> source, ImmutableList<TEdge> edges, bool isNext)
            where TEdge : IRelayEdge<TNode>
        {
            var more = GraphDecisions.AddMore(
                More.create(source.PageInfo.HasNextPage, source.PageInfo.HasPreviousPage), isNext, edges.Count != source.Edges.Count);
            return new Connection<TEdge, TNode>(
                edges,
                new PageInfo(
                    more.dtor_next,
                    more.dtor_previous,
                    edges.Select(e => e.Cursor).FirstOrDefault() ?? string.Empty,
                    edges.Select(e => e.Cursor).LastOrDefault() ?? string.Empty));
        }

#pragma warning disable CA1720 // Reason: this name is public, so changing it would break callers.
        public static Connection<TEdge, TNodeOut> Single<TEdge, TNodeOut>(this Connection<TEdge, TNodeOut> source)
#pragma warning restore CA1720
            where TEdge : IRelayEdge<TNodeOut>
            where TNodeOut : class
        {
            return new Connection<TEdge, TNodeOut>([source.Edges.Single()], source.PageInfo);
        }

        public static Connection<TEdge, TNodeOut> SingleOrDefault<TEdge, TNodeOut>(this Connection<TEdge, TNodeOut> source)
            where TEdge : IRelayEdge<TNodeOut>
            where TNodeOut : class
        {
            var edges = ImmutableList<TEdge>.Empty;
            var edge = source.Edges.SingleOrDefault();
            if (edge != null)
            {
                edges = edges.Add(edge);
            }

            return new Connection<TEdge, TNodeOut>(edges, source.PageInfo);
        }

        public static Connection<RelayEdge<TNodeOut>, TNodeOut> Select<TNodeIn, TNodeOut>(
            this Connection<RelayEdge<TNodeIn>, TNodeIn> source, Func<RelayEdge<TNodeIn>, int, RelayEdge<TNodeOut>> selector)
            where TNodeIn : class
            where TNodeOut : class
        {
            return new Connection<RelayEdge<TNodeOut>, TNodeOut>(
                [.. source.Edges.Select(selector)],
                source.PageInfo);
        }

        public static Connection<RelayEdge<TNodeOut>, TNodeOut> Select<TNodeIn, TNodeOut>(
            this Connection<RelayEdge<TNodeIn>, TNodeIn> source, Func<RelayEdge<TNodeIn>, RelayEdge<TNodeOut>> selector)
            where TNodeIn : class
            where TNodeOut : class
        {
            return new Connection<RelayEdge<TNodeOut>, TNodeOut>(
                [.. source.Edges.Select(selector)],
                source.PageInfo);
        }

        [SuppressMessage("Roslynator", "RCS1246", Justification = "If it is empty, First throws a more useful exception than an index does.")]
        public static Connection<TEdge, TNodeOut> First<TEdge, TNodeOut>(this Connection<TEdge, TNodeOut> source)
            where TEdge : IRelayEdge<TNodeOut>
            where TNodeOut : class
        {
            return new Connection<TEdge, TNodeOut>(
                [source.Edges.First()],
                source.PageInfo);
        }

        public static Connection<TEdge, TNodeOut> FirstOrDefault<TEdge, TNodeOut>(this Connection<TEdge, TNodeOut> source)
            where TEdge : IRelayEdge<TNodeOut>
            where TNodeOut : class
        {
            var edge = source.Edges.FirstOrDefault();
            var edges = edge != null ? [edge] : ImmutableList<TEdge>.Empty;
            return new Connection<TEdge, TNodeOut>(edges, source.PageInfo);
        }

        public static Connection<TEdge, TNode> Truncate<TEdge, TNode>(this Connection<TEdge, TNode> source, ConnectionArguments page)
            where TEdge : IRelayEdge<TNode>
            where TNode : class
        {
            if (source.Edges.Count <= page.Count())
            {
                return source;
            }

            // What is left out is on the next page, in the direction being read
            return ToPart(source, [.. source.Edges.Take(page.Count())], page.First != null);
        }

        /// <summary>
        /// Those after the item with the cursor that the page starts after, or all of them if it has none. This does not
        /// limit how many there are, which <see cref="Truncate"/> does.
        /// </summary>
        public static Connection<TEdge, TNode> GetPagedConnection<TEdge, TNode>(this Connection<TEdge, TNode> source, ConnectionArguments? page)
            where TEdge : IRelayEdge<TNode>
            where TNode : class
        {
            if (page == null || (string.IsNullOrWhiteSpace(page.After) && string.IsNullOrWhiteSpace(page.Before)))
            {
                return source;
            }

            if (!string.IsNullOrWhiteSpace(page.Before))
            {
                throw new NotSupportedException();
            }

            // Cursors are not in order, as they are encoded, so it is found by its place
            return From(source, IndexOf(source, page.After!) + 1);
        }

        public static Connection<RelayEdge<T>, T> ToConnection<T>(this IEnumerable<RelayEdge<T>> source)
        {
            var edges = source.ToImmutableList();

            var pageInfo = new PageInfo(
                    false,
                    false,
                    edges.Select(e => e.Cursor).FirstOrDefault() ?? string.Empty,
                    edges.Select(e => e.Cursor).LastOrDefault() ?? string.Empty);

            return new Connection<RelayEdge<T>, T>(edges, pageInfo);
        }

        public static ImmutableList<TNode> ToImmutableNodeList<TNode>(
            this Connection<RelayEdge<TNode>, TNode> source)
        // where TNode : INode
        {
            return [.. source.Edges.Select(e => e.Node)];
        }
    }
}
