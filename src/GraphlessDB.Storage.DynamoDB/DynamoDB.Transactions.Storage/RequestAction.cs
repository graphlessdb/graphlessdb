/*
 * Copyright (c) Small Trading Company Ltd (Destash.com).
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 *
 */

namespace GraphlessDB.DynamoDB.Transactions.Storage
{
    public enum RequestAction
    {
        Get = 0,
        Put = 1,
        Update = 2,
        Delete = 3,
        ConditionCheck = 4,
    }
}
