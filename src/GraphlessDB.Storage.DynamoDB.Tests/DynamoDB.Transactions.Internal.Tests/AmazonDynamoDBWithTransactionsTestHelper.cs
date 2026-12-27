using System;
using System.Linq;
using Amazon.DynamoDBv2;
using Amazon.DynamoDBv2.Model;

namespace GraphlessDB.DynamoDB.Transactions.Internal.Tests
{
    public static class AmazonDynamoDBWithTransactionsTestHelper
    {
        public static void ValidateRequest(AmazonDynamoDBRequest request)
        {
            switch (request)
            {
                case GetItemRequest getItemRequest:
                    ValidateRequest(getItemRequest);
                    return;
                case PutItemRequest putItemRequest:
                    ValidateRequest(putItemRequest);
                    return;
                case UpdateItemRequest updateItemRequest:
                    ValidateRequest(updateItemRequest);
                    return;
                case DeleteItemRequest deleteItemRequest:
                    ValidateRequest(deleteItemRequest);
                    return;
                case TransactWriteItemsRequest transactWriteItemsRequest:
                    ValidateRequest(transactWriteItemsRequest);
                    return;
                case TransactGetItemsRequest transactGetItemsRequest:
                    ValidateRequest(transactGetItemsRequest);
                    return;
                default:
                    throw new NotSupportedException();
            }
        }

        public static void ValidateRequest(GetItemRequest request)
        {
            if (request.AttributesToGet?.Count > 0)
            {
                throw new NotSupportedException("Legacy attributes on requests are not supported");
            }

            if (string.IsNullOrWhiteSpace(request.TableName))
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.Key?.Count == 0)
            {
                throw new InvalidOperationException("The request key cannot be empty");
            }
        }

        public static void ValidateRequest(PutItemRequest request)
        {
            if (request.ConditionalOperator != null || (request.Expected?.Count > 0))
            {
                throw new NotSupportedException("Legacy attributes on requests are not supported");
            }

            if (string.IsNullOrWhiteSpace(request.TableName))
            {
                throw new InvalidOperationException("TableName must not be null");
            }
        }

        public static void ValidateRequest(UpdateItemRequest request)
        {
            if (request.ConditionalOperator != null || (request.Expected?.Count > 0) || (request.AttributeUpdates?.Count > 0))
            {
                throw new NotSupportedException("Legacy attributes on requests are not supported");
            }

            if (string.IsNullOrWhiteSpace(request.TableName))
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.Key?.Count == 0)
            {
                throw new InvalidOperationException("The request key cannot be empty");
            }
        }

        public static void ValidateRequest(DeleteItemRequest request)
        {
            if (request.ConditionalOperator != null || (request.Expected?.Count > 0))
            {
                throw new NotSupportedException("Legacy attributes on requests are not supported");
            }

            if (string.IsNullOrWhiteSpace(request.TableName))
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.Key?.Count == 0)
            {
                throw new InvalidOperationException("The request key cannot be empty");
            }
        }

        public static void ValidateRequest(TransactGetItemsRequest request)
        {
            if (request.TransactItems?.Any(v => string.IsNullOrWhiteSpace(v.Get.TableName)) == true)
            {
                throw new InvalidOperationException("TableName must not be null");
            }

            if (request.TransactItems?.Any(v => v.Get.Key?.Count == 0) == true)
            {
                throw new InvalidOperationException("The request key cannot be empty");
            }
        }

        public static void ValidateRequest(TransactWriteItemsRequest request)
        {
            if (request.TransactItems?.Any(v => string.IsNullOrWhiteSpace(v.ConditionCheck?.TableName ?? v.Delete?.TableName ?? v.Put?.TableName ?? v.Update?.TableName)) == true)
            {
                throw new InvalidOperationException("TableName must not be null");
            }
        }

        public static string Combine(params string?[] expressions)
        {
            return string.Join(" AND ", expressions.Where(e => !string.IsNullOrWhiteSpace(e)).Select(e => e?.Trim()));
        }

        public static bool IsSupportedConditionExpression(ConditionCheck conditionCheck, string conditionExpressionFunction)
        {
            return conditionCheck.Key.Keys.Any(key => conditionCheck.ConditionExpression == $"{conditionExpressionFunction}({key})");
        }
    }
}
