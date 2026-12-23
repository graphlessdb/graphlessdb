/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

namespace GraphlessDB.Query.Services
{
    /// <summary>
    /// Where to start reading a query.
    /// </summary>
    /// <param name="Cursor">An item that the query returned before, or null to start with the first.</param>
    /// <param name="IsAt">Start with that item itself, to go on with what comes from it. Otherwise start after it.</param>
    internal readonly record struct QueryStart(string? Cursor, bool IsAt)
    {
        public static readonly QueryStart Beginning = new(null, false);

        public static QueryStart After(string? cursor)
        {
            return new QueryStart(cursor, false);
        }

        public static QueryStart At(string? cursor)
        {
            return new QueryStart(cursor, cursor != null);
        }
    }
}
