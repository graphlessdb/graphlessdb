/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using Amazon.DynamoDBv2.Model;
using GraphlessDB.Collections.Immutable;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    // An immutable class that can be used in map keys.  Does a copy of the attribute value
    // to prevent any member from being mutated.
    public sealed record ImmutableAttributeValue(
        string? S,
        string? N,
        ImmutableListSequence<byte>? B,
        ImmutableListSequence<RecordTuple<string, ImmutableAttributeValue>>? M,
        ImmutableListSequence<string>? NS,
        ImmutableListSequence<string>? SS,
        ImmutableListSequence<ImmutableListSequence<byte>>? BS,
        ImmutableListSequence<ImmutableAttributeValue>? L = null,
        bool? BOOL = null,
        bool? NULL = null)
    {
        public static ImmutableAttributeValue Create(AttributeValue value)
        {
            return new ImmutableAttributeValue(
                value.S,
                value.N,
                value.B?.ToArray().ToImmutableList().ToImmutableListSequence(),
                value.IsMSet ? value.M.OrderBy(v => v.Key, StringComparer.Ordinal).Select(v => new RecordTuple<string, ImmutableAttributeValue>(v.Key, Create(v.Value))).ToImmutableList().ToImmutableListSequence() : null,
                value.NS != null && value.NS.Count > 0 ? value.NS.ToImmutableList().ToImmutableListSequence() : null,
                value.SS != null && value.SS.Count > 0 ? value.SS?.ToImmutableList().ToImmutableListSequence() : null,
                value.BS != null && value.BS.Count > 0 ? value.BS?.Select(b => b.ToArray().ToImmutableList().ToImmutableListSequence()).ToImmutableList().ToImmutableListSequence() : null,
                value.IsLSet ? value.L.Select(Create).ToImmutableList().ToImmutableListSequence() : null,
                value.IsBOOLSet ? value.BOOL : null,
                value.NULL ? true : null);
        }

        // Any of these can be empty, except for sets
        public AttributeValue ToAttributeValue()
        {
            if (S != null)
            {
                return new AttributeValue { S = S };
            }

            if (N != null)
            {
                return new AttributeValue { N = N };
            }

            if (B != null)
            {
                return new AttributeValue { B = new MemoryStream([.. B.Items]) };
            }

            if (BOOL != null)
            {
                return new AttributeValue { BOOL = BOOL.Value };
            }

            if (NULL != null)
            {
                return new AttributeValue { NULL = NULL.Value };
            }

            if (M != null)
            {
                return new AttributeValue { M = M.Items.ToDictionary(k => k.Item1, v => v.Item2.ToAttributeValue()), IsMSet = true };
            }

            if (L != null)
            {
                return new AttributeValue { L = L.Items.Select(v => v.ToAttributeValue()).ToList(), IsLSet = true };
            }

            if (NS != null)
            {
                return new AttributeValue { NS = [.. NS.Items] };
            }

            if (SS != null)
            {
                return new AttributeValue { SS = [.. SS.Items] };
            }

            if (BS != null)
            {
                return new AttributeValue { BS = BS.Items.Select(b => new MemoryStream([.. b.Items])).ToList() };
            }

            throw new InvalidOperationException();
        }
    }
}
