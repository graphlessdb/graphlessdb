/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public interface ITransactionStore
    {
        /// <summary>
        /// Gets up to the limit of the transactions which match, wherever they are in the table.
        /// </summary>
        Task<ImmutableList<Transaction>> ListAsync(
            int limit,
            Func<Transaction, bool> predicate,
            CancellationToken cancellationToken);

        Dictionary<string, AttributeValue> GetKey(
            TransactionId id);

        /// <summary>
        /// Gets a check that fails unless the transaction is still active. Including it in the write that takes an
        /// item lock stops an item being locked for a transaction which has already finished.
        /// </summary>
        ConditionCheck GetActiveCheck(
            TransactionId id);

        Task<bool> ContainsAsync(
            TransactionId id,
            CancellationToken cancellationToken);

        Task AddAsync(
             Transaction transaction,
             CancellationToken cancellationToken);

        Task<Transaction> GetAsync(
            TransactionId id,
            bool forceFetch,
            CancellationToken cancellationToken);

        Task<Transaction> UpdateAsync(
            Transaction transaction,
            CancellationToken cancellationToken);

        Task<Transaction> AppendRequestAsync(
            Transaction transaction,
            AmazonDynamoDBRequest request,
            CancellationToken cancellationToken);

        Task RemoveAsync(
            TransactionId id,
            CancellationToken cancellationToken);
    }
}
