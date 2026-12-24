/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Security.Cryptography;
using System.Text;

namespace GraphlessDB.Domain.Graph
{
    public sealed class MutationId(string clientMutationId)
    {
        private const int MaxLength = 36;

        private int _index = -1;
        private readonly string _clientMutationId = clientMutationId;

        public static MutationId Create(string clientMutationId)
        {
            return new MutationId(clientMutationId);
        }

        public string Next()
        {
            _index += 1;

            // DynamoDB can only take idempotency keys up to 36 chars. Two that differ only after that must not be
            // the same, or the second write would be ignored.
            var key = $"{_index}-{_clientMutationId}";
            return key.Length <= MaxLength
                ? key
                : $"{_index}-{Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(_clientMutationId)))}"[..MaxLength];
        }
    }
}
