/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

namespace GraphlessDB.DynamoDB.Transactions
{
    public enum HouseKeepTransactionAction
    {
        None = 0,
        Removed = 1,
        RolledBack = 2,
        Committed = 3,
    }
}
