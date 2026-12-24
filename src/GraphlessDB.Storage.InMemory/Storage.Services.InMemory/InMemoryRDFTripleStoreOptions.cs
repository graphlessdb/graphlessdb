/**
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

namespace GraphlessDB.Storage.Services.InMemory
{
    public sealed record InMemoryRDFTripleStoreOptions
    {
        /// <summary>
        /// How out of date reads are, for testing code that will run on DynamoDB. Reads that are not consistent, and all
        /// queries by partition, do not see this number of the latest writes. DynamoDB usually catches up within a second,
        /// but here a read only does so after more writes. The default is 0, when every read sees every write.
        /// </summary>
        public int WritesBehind { get; set; }
    }
}
