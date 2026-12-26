using System.Collections.Generic;
using Amazon.DynamoDBv2.Model;
using Amazon.Runtime;

namespace GraphlessDB.DynamoDB
{
    public sealed class FailingAmazonDynamoDBOptions
    {
        public FailingAmazonDynamoDBOptions()
        {
            RequestsToFail = [];
            GetRequestsToTreatAsDeleted = [];
            GetRequestsToStub = [];
        }

        public HashSet<AmazonWebServiceRequest> RequestsToFail { get; }

        public HashSet<GetItemRequest> GetRequestsToTreatAsDeleted { get; }

        public Dictionary<GetItemRequest, Queue<GetItemResponse>> GetRequestsToStub { get; }
    }
}
